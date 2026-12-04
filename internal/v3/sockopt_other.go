//go:build !darwin && !linux

package v3

const tcpNotSentLowat = 0 // not supported: the option is skipped
