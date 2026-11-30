package transp

import "github.com/vskurikhin/raft/pkg/raft/contract"

// Имена типов для общего текста прототипов в транспортном пакете.
type (
	c1025Configuration = contract.Configuration
	c1025ConfigServer  = contract.ConfigServer
	c1025ServerID      = contract.ServerID
	c1025Address       = contract.ServerAddress
	c1025Suffrage      = contract.ServerSuffrage
)

const (
	c1025Voter    = contract.Voter
	c1025Nonvoter = contract.Nonvoter
)
