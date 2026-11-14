package push

type delivery struct {
	update Update
	frame  frame
}

func newDelivery(u Update) (delivery, error) {
	f, err := encode(updateMessage(u))

	return delivery{update: u, frame: f}, err
}
