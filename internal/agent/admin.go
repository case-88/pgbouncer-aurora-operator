// PgBouncer admin console commands: RELOAD, PAUSE, KILL, RESUME. The
// transport (the postgres wire to the admin database) is injected by
// cmd/agent; this file only owns which commands exist and their words.
package agent

// Console is the admin surface one apply drives. The fake in tests and
// the real wire implementation both satisfy it.
type Console interface {
	Reload() error
	Pause() error
	Kill() error
	Resume() error
}

// AdminConsole sends admin commands through an injected executor. Exec
// runs exactly one admin statement against PgBouncer's admin database.
type AdminConsole struct {
	Exec func(command string) error
}

func (c AdminConsole) Reload() error { return c.Exec("RELOAD") }
func (c AdminConsole) Pause() error  { return c.Exec("PAUSE") }
func (c AdminConsole) Kill() error   { return c.Exec("KILL") }
func (c AdminConsole) Resume() error { return c.Exec("RESUME") }
