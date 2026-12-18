// The event loop initializes and drains the shared notification pipe.
// A sender must enqueue its result before signaling.
extern fn dd_notify() = "dd_notify";
