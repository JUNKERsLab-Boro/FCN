//go:build !darwin && !linux

package v4

const tcpNotSentLowat = 0 // not supported: the option is skipped
