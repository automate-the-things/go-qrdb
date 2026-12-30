Fixed:

- **An in-process module call that ended early no longer reports success (#3799).** A unary call on the embedded module connection whose context was canceled, whose deadline passed or whose connection was closed while the handler ran now fails with that status, as over a listener, when the handler answers without an error. It used to copy the late reply and return nil.
