//go:build !dev

package tether

type clientTypes struct{}

func (*clientTypes) start() error                          { return nil }
func (*clientTypes) register(string, string, optionConfig) {}
func (*clientTypes) close()                                {}
