package bunqueue

// UpdateProgress reports progress (the server requires the job to be ACTIVE).
func (j *Job) UpdateProgress(progress float64, message string) error {
	command := map[string]any{"cmd": "Progress", "id": j.ID(), "progress": progress}
	if message != "" {
		command["message"] = message
	}
	_, err := j.connection.Call(command)
	return err
}

// Log appends a log line to the job.
func (j *Job) Log(message string, level string) error {
	command := map[string]any{"cmd": "AddLog", "id": j.ID(), "message": message}
	if level != "" {
		command["level"] = level
	}
	_, err := j.connection.Call(command)
	return err
}

// ExtendLock renews this job's lock for durationMs more milliseconds. Call it
// from inside a long-running processor when the heartbeat interval alone is
// not enough.
func (j *Job) ExtendLock(durationMs int) error {
	_, err := j.connection.Call(map[string]any{
		"cmd":      "ExtendLock",
		"id":       j.ID(),
		"token":    j.Token,
		"duration": durationMs,
	})
	return err
}

// GetState fetches the job's current state from the server.
func (j *Job) GetState() (string, error) {
	response, err := j.connection.Call(map[string]any{"cmd": "GetState", "id": j.ID()})
	if err != nil {
		return "", err
	}
	return asString(response["state"]), nil
}

// GetResult fetches the job's persisted result, if any.
func (j *Job) GetResult() (any, error) {
	response, err := j.connection.Call(map[string]any{"cmd": "GetResult", "id": j.ID()})
	if err != nil {
		return nil, err
	}
	return response["result"], nil
}

// MoveToDelayed moves this job back to delayed state using its bound lock token when active.
func (j *Job) MoveToDelayed(delayMs int) error {
	_, err := j.connection.Call(compact(map[string]any{
		"cmd":   "MoveToDelayed",
		"id":    j.ID(),
		"delay": delayMs,
		"token": nonEmpty(j.Token),
	}))
	if err == nil {
		j.markExternallyTransitioned()
	}
	return err
}

// MoveToWaitingChildren moves an active job to waiting-children using its bound lock token.
func (j *Job) MoveToWaitingChildren() (bool, error) {
	response, err := j.connection.Call(compact(map[string]any{
		"cmd":   "MoveToWaitingChildren",
		"id":    j.ID(),
		"token": nonEmpty(j.Token),
	}))
	if err != nil {
		return false, err
	}
	moved := asBool(asMap(response["data"])["moved"])
	if moved {
		j.markExternallyTransitioned()
	}
	return moved, nil
}

// MoveToWait moves this job to waiting state using its bound lock token when active.
func (j *Job) MoveToWait() error {
	_, err := j.connection.Call(compact(map[string]any{
		"cmd":   "MoveToWait",
		"id":    j.ID(),
		"token": nonEmpty(j.Token),
	}))
	if err == nil {
		j.markExternallyTransitioned()
	}
	return err
}

// ChangeDelay updates this job's remaining delay using its bound lock token when active.
func (j *Job) ChangeDelay(delayMs int) error {
	_, err := j.connection.Call(compact(map[string]any{
		"cmd":   "ChangeDelay",
		"id":    j.ID(),
		"delay": delayMs,
		"token": nonEmpty(j.Token),
	}))
	if err == nil {
		j.markExternallyTransitioned()
	}
	return err
}

// Discard marks this job so it will not be retried again, passing its bound lock token when active.
func (j *Job) Discard() error {
	_, err := j.connection.Call(compact(map[string]any{
		"cmd":   "Discard",
		"id":    j.ID(),
		"token": nonEmpty(j.Token),
	}))
	if err == nil {
		j.markExternallyTransitioned()
	}
	return err
}
