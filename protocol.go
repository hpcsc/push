package push

// Protocol is the WebSocket protocol that SocketHandler selects when the client offers it. A browser fails the
// handshake when it offers protocols and the server selects none.
const Protocol = "push.v1"
