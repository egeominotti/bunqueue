package bunqueue

import "fmt"

type pullBatchReply struct {
	expectedQueue  string
	expectedWorker string
	hasJobs        bool
	jobsNotArray   bool
	jobs           []*wireJob
	hasTokens      bool
	tokensNil      bool
	tokensNotArray bool
	tokens         []string
}

func (p *pullBatchReply) decode(body []byte, expectedReqID string) (frameEnvelope, error) {
	p.hasJobs, p.jobsNotArray, p.jobs = false, false, nil
	p.hasTokens, p.tokensNil, p.tokensNotArray, p.tokens = false, false, false, nil
	it, err := newRootMapIter(body, expectedReqID)
	if err != nil {
		return it.env, err
	}
	for {
		k, ok, err := it.next()
		if err != nil || !ok {
			return it.env, err
		}
		switch string(k) {
		case "jobs":
			if err := p.decodeJobs(&it.r); err != nil {
				return it.env, err
			}
		case "tokens":
			if err := p.decodeTokens(&it.r); err != nil {
				return it.env, err
			}
		default:
			if err := it.r.skipValue(); err != nil {
				return it.env, err
			}
		}
	}
}

func (p *pullBatchReply) decodeJobs(r *mpReader) error {
	p.hasJobs, p.jobsNotArray, p.jobs = true, false, nil
	m, ok, err := r.readArrayHeader()
	if err != nil {
		return err
	}
	if !ok {
		p.jobsNotArray = true
		return r.skipValue()
	}
	if m == 0 {
		return nil
	}
	p.jobs = make([]*wireJob, m)
	for i := range m {
		wj, ok, err := decodeWireJob(r, p.expectedQueue, p.expectedWorker)
		if err != nil {
			return err
		}
		if !ok {
			if err := r.skipValue(); err != nil {
				return err
			}
			continue
		}
		p.jobs[i] = wj
	}
	return nil
}

func (p *pullBatchReply) decodeTokens(r *mpReader) error {
	p.hasTokens, p.tokensNil, p.tokensNotArray, p.tokens = true, false, false, nil
	if isNil, err := r.consumeNilOrExt0(); err != nil || isNil {
		p.tokensNil = true
		return err
	}
	m, ok, err := r.readArrayHeader()
	if err != nil {
		return err
	}
	if !ok {
		p.tokensNotArray = true
		return r.skipValue()
	}
	if m == 0 {
		return nil
	}
	p.tokens = make([]string, m)
	for i := range m {
		if s, ok, err := r.readString(); err != nil {
			return err
		} else if ok {
			p.tokens[i] = s
		} else if err := r.skipValue(); err != nil {
			return err
		}
	}
	return nil
}

func (p *pullBatchReply) validate() ([]pulledJob, error) {
	if !p.hasJobs || p.jobsNotArray {
		return nil, fmt.Errorf("invalid PULLB response: jobs must be an array")
	}
	if len(p.jobs) == 0 {
		if p.hasTokens && !p.tokensNil && (p.tokensNotArray || len(p.tokens) != 0) {
			return nil, fmt.Errorf("invalid PULLB response: tokens length mismatch")
		}
		return nil, nil
	}
	if !p.hasTokens || p.tokensNil || p.tokensNotArray || len(p.tokens) != len(p.jobs) {
		return nil, fmt.Errorf("invalid PULLB response: tokens must match jobs length")
	}
	batch := make([]pulledJob, len(p.jobs))
	for i, wj := range p.jobs {
		if wj == nil {
			return nil, fmt.Errorf("invalid PULLB response: job at index %d is not a map", i)
		}
		if !wj.idIsStr || wj.id == "" {
			return nil, fmt.Errorf("invalid PULLB response: job at index %d missing non-empty string id", i)
		}
		if p.tokens[i] == "" {
			return nil, fmt.Errorf("invalid PULLB response: token at index %d must be a non-empty string", i)
		}
		batch[i] = pulledJob{wire: wj, id: wj.id, token: p.tokens[i]}
	}
	return batch, nil
}

type getJobsReply struct {
	expectedQueue string
	jobs          []*wireJob
}

func (g *getJobsReply) decode(body []byte, expectedReqID string) (frameEnvelope, error) {
	g.jobs = nil
	it, err := newRootMapIter(body, expectedReqID)
	if err != nil {
		return it.env, err
	}
	for {
		k, ok, err := it.next()
		if err != nil || !ok {
			return it.env, err
		}
		if string(k) != "jobs" {
			if err := it.r.skipValue(); err != nil {
				return it.env, err
			}
			continue
		}
		m, ok, err := it.r.readArrayHeader()
		if err != nil {
			return it.env, err
		}
		if !ok {
			g.jobs = nil
			if err := it.r.skipValue(); err != nil {
				return it.env, err
			}
			continue
		}
		g.jobs = make([]*wireJob, m)
		for i := range m {
			wj, ok, err := decodeWireJob(&it.r, g.expectedQueue, "")
			if err != nil {
				return it.env, err
			}
			if !ok {
				if err := it.r.skipValue(); err != nil {
					return it.env, err
				}
				wj = &wireJob{}
			}
			g.jobs[i] = wj
		}
	}
}
