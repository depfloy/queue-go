// Package depfloyqueue lets Depfloy monitor the queues of a Laravel Go application.
//
// Install it with one line in bootstrap/app.go:
//
//	Packages: []laravel.Package{depfloyqueue.New()},
//
// It adds the depfloy:queue-stats console command (queue sizes as JSON lines on stdout) and,
// when DEPFLOY_QUEUE_SOCKET is set, sends one unix datagram per finished job attempt to that
// socket. It never sends job payloads, arguments or error messages: only the job name and the
// error's type name.
//
// Every name taken from the framework lives in framework.go; the rest of the package uses only
// the standard library.
package depfloyqueue

import "time"

// Wire protocol v1 names. Each is defined once so a rename is one edit.
const (
	// LayerVersion is this module's version, reported as layer_version.
	LayerVersion = "0.1.0"

	// CommandName is the console command that prints queue snapshots.
	CommandName = "depfloy:queue-stats"
	// EnvSocket names the unix datagram socket job events go to. Unset or empty: no events.
	EnvSocket = "DEPFLOY_QUEUE_SOCKET"
	// EnvWatch lists extra queues to watch, as conn:queue,conn:queue.
	EnvWatch = "DEPFLOY_QUEUE_WATCH"

	protocolVersion = 1
	runtimeName     = "go"
	typeSnapshot    = "snapshot"
	typeJob         = "job"

	outcomeSucceeded = "succeeded"
	outcomeFailed    = "failed"
	outcomeReleased  = "released"
	outcomeDiscarded = "discarded"

	// maxDatagram is the protocol's limit for one job event.
	maxDatagram = 4096
	// maxName is the limit, in characters, for job, exception, queue and reason.
	maxName = 255
	// maxConnection, maxDriver, maxVersion: the platform refuses a whole batch over these
	// (wire protocol revision 3 item 8), so the layer cuts here.
	maxConnection = 64
	maxDriver     = 32
	maxVersion    = 64
	// rowTimeout bounds one queue's size query so a dead backend cannot stall the command.
	rowTimeout = 5 * time.Second
	// stashLimit bounds the failed-attempt exception types kept until their JobProcessed.
	stashLimit = 1024

	reasonNoDepth     = "driver has no depth query"
	reasonUnknownConn = "connection is not configured"
	driverUnknown     = "unknown"
	driverCustom      = "custom"
)
