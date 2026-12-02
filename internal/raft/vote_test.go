package raft

import "testing"

func TestLogUpToDate_LastEntries_CompareTermThenIndex(t *testing.T) {
	tests := []struct {
		name                string
		candTerm, candIndex uint64
		ownTerm, ownIndex   uint64
		want                bool
	}{
		{"mismo término, más largo", 7, 9, 7, 8, true},
		{"mismo término, misma longitud", 7, 8, 7, 8, true},
		{"mismo término, más corto", 7, 5, 7, 8, false},
		{"término mayor aunque más corto", 3, 4, 2, 9, true},
		{"término menor aunque más largo", 2, 9, 3, 4, false},
		{"los dos logs vacíos", 0, 0, 0, 0, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := logUpToDate(tt.candTerm, tt.candIndex, tt.ownTerm, tt.ownIndex)
			if got != tt.want {
				t.Errorf("logUpToDate(%d, %d, %d, %d) = %v; quiero %v",
					tt.candTerm, tt.candIndex, tt.ownTerm, tt.ownIndex, got, tt.want)
			}
		})
	}
}

func TestDecideVote_Requests_ApplyVotingRules(t *testing.T) {
	// Votante de referencia: término 7, sin voto, log que termina en (índice 8, término 7).
	base := VoterState{CurrentTerm: 7, LastLogIndex: 8, LastLogTerm: 7}
	tests := []struct {
		name     string
		state    VoterState
		req      RequestVoteRequest
		wantNext VoterState
		wantResp RequestVoteResponse
	}{
		{
			name:     "término menor: rechaza sin cambiar nada",
			state:    base,
			req:      RequestVoteRequest{Term: 6, CandidateID: "n3", LastLogIndex: 9, LastLogTerm: 7},
			wantNext: base,
			wantResp: RequestVoteResponse{Term: 7},
		},
		{
			name:     "término mayor y log al día: adopta el término y vota",
			state:    base,
			req:      RequestVoteRequest{Term: 8, CandidateID: "n3", LastLogIndex: 8, LastLogTerm: 7},
			wantNext: VoterState{CurrentTerm: 8, VotedFor: "n3", LastLogIndex: 8, LastLogTerm: 7},
			wantResp: RequestVoteResponse{Term: 8, VoteGranted: true},
		},
		{
			name:     "ya votó a otro en este término: rechaza",
			state:    VoterState{CurrentTerm: 8, VotedFor: "n3", LastLogIndex: 8, LastLogTerm: 7},
			req:      RequestVoteRequest{Term: 8, CandidateID: "n5", LastLogIndex: 9, LastLogTerm: 7},
			wantNext: VoterState{CurrentTerm: 8, VotedFor: "n3", LastLogIndex: 8, LastLogTerm: 7},
			wantResp: RequestVoteResponse{Term: 8},
		},
		{
			name:     "petición repetida del mismo candidato: vuelve a conceder",
			state:    VoterState{CurrentTerm: 8, VotedFor: "n3", LastLogIndex: 8, LastLogTerm: 7},
			req:      RequestVoteRequest{Term: 8, CandidateID: "n3", LastLogIndex: 8, LastLogTerm: 7},
			wantNext: VoterState{CurrentTerm: 8, VotedFor: "n3", LastLogIndex: 8, LastLogTerm: 7},
			wantResp: RequestVoteResponse{Term: 8, VoteGranted: true},
		},
		{
			name:     "votó en un término anterior: el voto nuevo queda libre",
			state:    VoterState{CurrentTerm: 7, VotedFor: "n2", LastLogIndex: 8, LastLogTerm: 7},
			req:      RequestVoteRequest{Term: 8, CandidateID: "n3", LastLogIndex: 8, LastLogTerm: 7},
			wantNext: VoterState{CurrentTerm: 8, VotedFor: "n3", LastLogIndex: 8, LastLogTerm: 7},
			wantResp: RequestVoteResponse{Term: 8, VoteGranted: true},
		},
		{
			name:     "nodo aislado con término alto y log atrasado: adopta el término pero no vota",
			state:    base,
			req:      RequestVoteRequest{Term: 12, CandidateID: "n5", LastLogIndex: 5, LastLogTerm: 7},
			wantNext: VoterState{CurrentTerm: 12, LastLogIndex: 8, LastLogTerm: 7},
			wantResp: RequestVoteResponse{Term: 12},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			next, resp := decideVote(tt.state, tt.req)
			if next != tt.wantNext {
				t.Errorf("estado = %+v; quiero %+v", next, tt.wantNext)
			}
			if resp != tt.wantResp {
				t.Errorf("respuesta = %+v; quiero %+v", resp, tt.wantResp)
			}
		})
	}
}

func TestDecideVote_TwoCandidatesSameTerm_GrantsOnlyOne(t *testing.T) {
	s := VoterState{CurrentTerm: 7, LastLogIndex: 8, LastLogTerm: 7}
	granted := 0
	for _, c := range []NodeID{"n3", "n5", "n2"} {
		var resp RequestVoteResponse
		s, resp = decideVote(s, RequestVoteRequest{Term: 8, CandidateID: c, LastLogIndex: 8, LastLogTerm: 7})
		if resp.VoteGranted {
			granted++
		}
	}
	if granted != 1 || s.VotedFor != "n3" {
		t.Errorf("votos concedidos = %d, VotedFor = %q; quiero 1 y \"n3\"", granted, s.VotedFor)
	}
}

func TestDecidePreVote_Requests_GrantOnlyWithoutLeader(t *testing.T) {
	s := VoterState{CurrentTerm: 7, VotedFor: "n1", LastLogIndex: 8, LastLogTerm: 7}
	tests := []struct {
		name            string
		req             PreVoteRequest
		heardFromLeader bool
		want            PreVoteResponse
	}{
		{"log al día y sin líder: concede", PreVoteRequest{Term: 8, CandidateID: "n3", LastLogIndex: 8, LastLogTerm: 7}, false, PreVoteResponse{Term: 7, Granted: true}},
		{"ha oído al líder hace poco: rechaza", PreVoteRequest{Term: 8, CandidateID: "n5", LastLogIndex: 8, LastLogTerm: 7}, true, PreVoteResponse{Term: 7}},
		{"log del candidato atrasado: rechaza", PreVoteRequest{Term: 13, CandidateID: "n5", LastLogIndex: 5, LastLogTerm: 7}, false, PreVoteResponse{Term: 7}},
		{"término propuesto igual al actual: rechaza", PreVoteRequest{Term: 7, CandidateID: "n3", LastLogIndex: 8, LastLogTerm: 7}, false, PreVoteResponse{Term: 7}},
		{"término propuesto menor: rechaza", PreVoteRequest{Term: 5, CandidateID: "n3", LastLogIndex: 9, LastLogTerm: 7}, false, PreVoteResponse{Term: 7}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := decidePreVote(s, tt.req, tt.heardFromLeader)
			if got != tt.want {
				t.Errorf("respuesta = %+v; quiero %+v", got, tt.want)
			}
		})
	}
}
