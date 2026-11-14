package push

type Access interface {
	CanSubscribe(user, topic string) bool
}
