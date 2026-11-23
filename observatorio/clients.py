"""Productores y consumidores de la web: hablan con el gateway por gRPC, el
mismo camino que cualquier cliente del contrato, y llevan la cuenta de lo que
enviaron y recibieron para poder pintarlo.

No reintentan nunca una escritura: cada registro lleva un valor nuevo
(«p1-17»), así que una repetición en el log sería un efecto del sistema.
"""

import threading
import time
import uuid

import grpc

from prototype import batch
from prototype.gateway.server import pb, pb_grpc
from prototype.tests.test_batch import make_batch

ERR = pb.ErrorCode
ACKS = {"all": pb.ACKS_ALL, "leader": pb.ACKS_LEADER, "none": pb.ACKS_NONE}
RPC_TIMEOUT = 8.0      # s: margen sobre el timeout_ms de Produce


def split_batches(data: bytes) -> list[bytes]:
    out, pos = [], 0
    while pos < len(data):
        end = pos + batch.LENGTH_PREFIX_SIZE + batch.read_batch_length(data, pos)
        out.append(data[pos:end])
        pos = end
    return out


class Client(threading.Thread):
    """Base: un hilo con su propio canal, que se rehace si el gateway cambia de puerto."""

    def __init__(self, name: str, cluster, emit):
        super().__init__(daemon=True, name=name)
        self.cluster, self.emit = cluster, emit
        self.mode = "en marcha"          # en marcha | pausado | parado | caído
        self.last_error = ""
        self._endpoint = None
        self._channel = None

    def stub(self, kind):
        if self._endpoint != self.cluster.endpoint:
            if self._channel:
                self._channel.close()
            self._endpoint = self.cluster.endpoint
            self._channel = grpc.insecure_channel(self._endpoint)
        return {"log": pb_grpc.LogStub, "groups": pb_grpc.GroupsStub}[kind](self._channel)

    def running(self) -> bool:
        return self.mode in ("en marcha", "pausado")

    def wait_if_paused(self) -> bool:
        """True si hay que seguir; un cliente pausado no hace nada, ni latir."""
        while self.mode == "pausado":
            time.sleep(0.1)
        return self.mode == "en marcha"


class Producer(Client):
    def __init__(self, name, cluster, emit, topic, partition, acks, rate):
        super().__init__(name, cluster, emit)
        self.topic, self.partition, self.acks, self.rate = topic, partition, acks, rate
        self.seq = 0
        self.counts = {"ok": 0, "fail": 0, "indeterminate": 0}
        self.last_offset = None
        self.last_latency_ms = None
        self._last_result = None

    def run(self):
        while self.running():
            if not self.wait_if_paused():
                break
            self.seq += 1
            value = f"{self.name}-{self.seq}".encode()
            t0 = time.monotonic()
            try:
                resp = self.stub("log").Produce(pb.ProduceRequest(
                    topic=self.topic, partition=self.partition, acks=ACKS[self.acks], timeout_ms=5000,
                    record_batch=make_batch([value], key=self.name.encode())), timeout=RPC_TIMEOUT)
                if resp.error == ERR.ERROR_CODE_NONE:
                    result, detail = "ok", f"offset {resp.base_offset}"
                    self.last_offset = resp.base_offset
                elif resp.error == ERR.ERROR_CODE_REQUEST_TIMED_OUT:
                    result, detail = "indeterminate", ERR.Name(resp.error)
                else:
                    result, detail = "fail", ERR.Name(resp.error)
            except grpc.RpcError as error:     # canal caído o plazo vencido: no se sabe
                result, detail = "indeterminate", f"gRPC {error.code().name}"
            self.last_latency_ms = round((time.monotonic() - t0) * 1000, 1)
            self.counts[result] += 1
            if result != "ok":
                self.last_error = detail
            if result != self._last_result:    # solo los cambios, para no inundar la línea de tiempo
                self.emit("productor", f"{self.name}: {value.decode()} → {result} ({detail})")
                self._last_result = result
            time.sleep(max(0.0, 1 / self.rate - (time.monotonic() - t0)))

    def view(self):
        return {"name": self.name, "mode": self.mode, "topic": self.topic, "partition": self.partition,
                "acks": self.acks, "rate": self.rate, "sent": self.seq, **self.counts,
                "last_offset": self.last_offset, "last_latency_ms": self.last_latency_ms,
                "last_error": self.last_error}


class Consumer(Client):
    """Miembro de un grupo según el contrato: latidos con su época, suelta lo que
    ya no le toca (confirmando antes su posición), lee lo que tiene y confirma."""

    def __init__(self, name, cluster, emit, group, topic):
        super().__init__(name, cluster, emit)
        self.group, self.topic = group, topic
        self.member_id = f"{name}-{uuid.uuid4().hex[:6]}"
        self.epoch = 0
        self.owned: set[int] = set()
        self.pending: list[int] = []
        self.positions: dict[int, int] = {}
        self.consumed = 0
        self.interval = 1.0

    def tp(self, p):
        return pb.TopicPartition(topic=self.topic, partition=p)

    def commit(self, partitions):
        offsets = [pb.OffsetCommit(topic_partition=self.tp(p), next_offset=self.positions[p])
                   for p in partitions if p in self.positions]
        if not offsets:
            return
        resp = self.stub("groups").CommitOffsets(pb.CommitOffsetsRequest(
            group_id=self.group, member_id=self.member_id, member_epoch=self.epoch, offsets=offsets),
            timeout=RPC_TIMEOUT)
        if resp.error != ERR.ERROR_CODE_NONE:
            self.last_error = f"commit: {ERR.Name(resp.error)}"

    def heartbeat(self):
        resp = self.stub("groups").Heartbeat(pb.HeartbeatRequest(
            group_id=self.group, member_id=self.member_id, member_epoch=self.epoch,
            topics=[self.topic] if self.epoch == 0 else [],
            owned_partitions=[self.tp(p) for p in sorted(self.owned)]), timeout=RPC_TIMEOUT)
        if resp.error in (ERR.ERROR_CODE_ILLEGAL_GENERATION, ERR.ERROR_CODE_UNKNOWN_MEMBER):
            self.emit("consumidor", f"{self.name}: {ERR.Name(resp.error)} → suelta todo y vuelve a entrar")
            self.owned, self.epoch = set(), 0
            return
        if resp.error != ERR.ERROR_CODE_NONE:
            self.last_error = f"heartbeat: {ERR.Name(resp.error)}"
            return
        if resp.heartbeat_interval_ms:
            self.interval = resp.heartbeat_interval_ms / 1000
        assigned = {tp.partition for tp in resp.assignment.partitions if tp.topic == self.topic}
        self.pending = sorted(tp.partition for tp in resp.pending.partitions if tp.topic == self.topic)
        released = self.owned - assigned
        if released:
            self.commit(released)              # el contrato pide confirmar antes de soltar
            self.emit("consumidor", f"{self.name} suelta {sorted(released)}")
        gained = assigned - self.owned
        if gained:
            resp_c = self.stub("groups").FetchCommittedOffsets(pb.FetchCommittedOffsetsRequest(
                group_id=self.group, topic_partitions=[self.tp(p) for p in gained]), timeout=RPC_TIMEOUT)
            committed = {c.topic_partition.partition: c.next_offset for c in resp_c.offsets}
            for p in gained:
                self.positions[p] = committed.get(p, 0)
            self.emit("consumidor", f"{self.name} recibe {sorted(gained)} (desde "
                      f"{ {p: self.positions[p] for p in sorted(gained)} })")
        if resp.member_epoch != self.epoch:
            self.emit("consumidor", f"{self.name}: época {self.epoch} → {resp.member_epoch}")
        self.owned, self.epoch = assigned, resp.member_epoch

    def poll(self):
        for p in sorted(self.owned):
            resp = self.stub("log").Fetch(pb.FetchRequest(
                topic=self.topic, partition=p, offset=self.positions.get(p, 0),
                max_bytes=1 << 20, max_wait_ms=0), timeout=RPC_TIMEOUT)
            if resp.error != ERR.ERROR_CODE_NONE:
                self.last_error = f"fetch p{p}: {ERR.Name(resp.error)}"
                continue
            for b in split_batches(resp.record_batches):
                for r in batch.records(b):
                    if r.offset >= self.positions.get(p, 0):
                        self.consumed += 1
                        self.positions[p] = r.offset + 1
        self.commit(self.owned)

    def run(self):
        next_beat = 0.0
        while self.running():
            if not self.wait_if_paused():
                break
            try:
                if time.monotonic() >= next_beat:
                    self.heartbeat()
                    next_beat = time.monotonic() + min(self.interval, 1.0)
                if self.epoch > 0:
                    self.poll()
            except grpc.RpcError as error:
                self.last_error = f"gRPC {error.code().name}"
            time.sleep(0.3)
        if self.mode == "parado":              # salida ordenada; «caído» no avisa a nadie
            try:
                self.commit(self.owned)
                self.epoch, self.owned = -1, set()
                self.heartbeat_leave()
            except grpc.RpcError:
                pass

    def heartbeat_leave(self):
        self.stub("groups").Heartbeat(pb.HeartbeatRequest(
            group_id=self.group, member_id=self.member_id, member_epoch=-1), timeout=RPC_TIMEOUT)
        self.emit("consumidor", f"{self.name} sale del grupo")

    def view(self):
        return {"name": self.name, "mode": self.mode, "group": self.group, "topic": self.topic,
                "member_id": self.member_id, "epoch": self.epoch, "owned": sorted(self.owned),
                "pending": self.pending, "positions": {str(k): v for k, v in sorted(self.positions.items())},
                "consumed": self.consumed, "last_error": self.last_error}
