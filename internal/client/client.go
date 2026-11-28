// Package client dials the job queue server.
//
// gRPC keeps one long-lived HTTP/2 connection, so behind a plain Kubernetes
// Service every request from a client would go to the one server pod it
// first connected to. Dial with a "dns:///" address of a headless Service
// (one A record per pod) and round_robin spreads calls across all server
// pods, re-resolving when pods come and go.
package client

import (
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const serviceConfig = `{"loadBalancingConfig": [{"round_robin": {}}]}`

// Dial returns a connection to addr, e.g. "localhost:7070" or
// "dns:///jobqueue-server-headless.jq:7070".
func Dial(addr string) (*grpc.ClientConn, error) {
	return grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultServiceConfig(serviceConfig),
	)
}
