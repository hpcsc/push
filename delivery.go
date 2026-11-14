package push

type delivery struct {
	event Event
	frame frame
}

func newDelivery(e Event) (delivery, error) {
	f, err := encode(eventMessage(e))

	return delivery{event: e, frame: f}, err
}
