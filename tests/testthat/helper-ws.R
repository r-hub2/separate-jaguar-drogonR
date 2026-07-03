# Helpers for WebSocket end-to-end tests. The `websocket` client is
# event-driven and dispatches via later, so in a non-interactive session
# we must drive the loop ourselves.

# Drive later's loop until pred() is TRUE or timeout. Returns pred's final
# value (so callers can assert on it).
ws_pump_until <- function(pred, timeout = 10) {
  deadline <- Sys.time() + timeout
  repeat {
    if (isTRUE(pred())) return(TRUE)
    later::run_now(timeoutSecs = 0.05)
    if (Sys.time() > deadline) return(FALSE)
  }
}

# Open a WS connection and return a small handle collecting lifecycle
# state. `record` accumulates every received message in order; `state`
# tracks open/closed and any error. Call ws_pump_until() on the handle's
# predicates to wait for events.
ws_open <- function(port, path, timeout = 10) {
  url <- sprintf("ws://127.0.0.1:%d%s", port, path)
  h <- new.env(parent = emptyenv())
  h$open     <- FALSE
  h$closed   <- FALSE
  h$error    <- FALSE
  h$messages <- character(0)
  h$ws <- websocket::WebSocket$new(url, autoConnect = FALSE)
  h$ws$onOpen(function(event)  h$open   <- TRUE)
  h$ws$onClose(function(event) h$closed <- TRUE)
  h$ws$onError(function(event) h$error  <- TRUE)
  h$ws$onMessage(function(event)
    h$messages[[length(h$messages) + 1L]] <- event$data)
  h$ws$connect()
  if (!ws_pump_until(function() h$open || h$error, timeout)) {
    stop(sprintf("WS did not open on %s within %ds", url, timeout))
  }
  h
}

# Wait until the handle has collected at least `n` messages.
ws_wait_messages <- function(h, n, timeout = 10) {
  ws_pump_until(function() length(h$messages) >= n, timeout)
}
