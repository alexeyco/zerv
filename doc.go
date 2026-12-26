// Package zerv runs gRPC and HTTP endpoints and background workers under one context.
//
// Create a server with NewServer, add endpoints or workers, then call Server.Run.
// Server.Worker accepts a long-running function that cooperates with cancellation.
// Server.JetStream manages a pull subscription and settles each Message based
// on the handler's result.
// Server.Probe shares readiness across gRPC endpoints and optional HTTP checks.
package zerv
