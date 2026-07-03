# dr_ws_cpp: WebSocket routes served entirely by a compiled C backend
# (drogonRtestbackend) with no per-frame trip through R. Covers the
# IO-thread echo path and a detached-thread streaming path (which
# exercises the conn_id handle staying valid for lookup across threads).
# Heavy: builds the backend, spawns a real server, uses a real WS client.

free_port <- function() sample(20000:65000, 1)

wait_ready <- function(port, path = "/__ping__", timeout = 10) {
  Sys.sleep(0.5)
  deadline <- Sys.time() + timeout
  url <- sprintf("http://127.0.0.1:%d%s", port, path)
  repeat {
    ok <- tryCatch({
      r <- httr2::request(url) |>
        httr2::req_timeout(1) |>
        httr2::req_error(is_error = function(resp) FALSE) |>
        httr2::req_perform()
      !is.null(r)
    }, error = function(e) FALSE)
    if (isTRUE(ok)) return(invisible(TRUE))
    if (Sys.time() > deadline) {
      stop(sprintf("server did not become reachable on :%d within %ds",
                   port, timeout))
    }
    Sys.sleep(0.1)
  }
}

# Spawn the cpp WS server via the shared cpp server-script, passing the
# backend libdir so the child can load drogonRtestbackend.
spawn_ws_cpp_server <- function(ws_routes, port, libdir) {
  script <- testthat::test_path("server-script-cpp.R")
  rds    <- tempfile("drogonR-wscpp-", fileext = ".rds")
  # server-script-cpp.R has no HTTP ping route by itself for WS-only
  # configs, so include a trivial one via the unary echo backend.
  routes <- c(
    list(list(method = "POST", path = "/__ping__",
              package = "drogonRtestbackend", callable = "echo")),
    ws_routes)
  saveRDS(list(port = port, routes = routes), rds)
  child_libs <- paste(c(libdir, .libPaths()), collapse = .Platform$path.sep)
  proc <- processx::process$new(
    command = file.path(R.home("bin"), "Rscript"),
    args    = c("--no-save", "--no-restore",
                "--no-init-file", "--no-site-file", script, rds),
    env     = c(Sys.getenv(), R_LIBS = child_libs),
    stdout  = "|", stderr = "|")
  attr(proc, "rds") <- rds
  proc
}

stop_ws_cpp_server <- function(proc) {
  rds <- attr(proc, "rds")
  if (proc$is_alive()) tryCatch(proc$kill(), error = function(e) NULL)
  if (!is.null(rds) && file.exists(rds)) unlink(rds, force = TRUE)
}

# Wait for the cpp server: its ping is a POST /echo, so probe with a
# short HTTP POST rather than the GET-based wait_ready above.
wait_ready_post <- function(port, timeout = 10) {
  Sys.sleep(0.5)
  deadline <- Sys.time() + timeout
  url <- sprintf("http://127.0.0.1:%d/__ping__", port)
  repeat {
    ok <- tryCatch({
      httr2::request(url) |>
        httr2::req_method("POST") |>
        httr2::req_body_raw(charToRaw("x"), type = "text/plain") |>
        httr2::req_timeout(1) |>
        httr2::req_error(is_error = function(resp) FALSE) |>
        httr2::req_perform()
      TRUE
    }, error = function(e) FALSE)
    if (isTRUE(ok)) return(invisible(TRUE))
    if (Sys.time() > deadline) {
      stop(sprintf("cpp server did not come up on :%d within %ds",
                   port, timeout))
    }
    Sys.sleep(0.1)
  }
}

test_that("dr_ws_cpp: C backend echoes frames and greets on connect", {
  skip_on_os("windows")
  skip_if_not_installed("httr2")
  skip_if_not_installed("processx")
  skip_if_not_installed("websocket")
  libdir <- ensure_cpp_backend()

  port <- free_port()
  proc <- spawn_ws_cpp_server(
    list(list(kind = "ws", method = "GET", path = "/ws/echo",
              package = "drogonRtestbackend", callable = "ws_echo")),
    port, libdir)
  on.exit(stop_ws_cpp_server(proc), add = TRUE)
  wait_ready_post(port)

  h <- ws_open(port, "/ws/echo")
  # backend greets on connect
  expect_true(ws_wait_messages(h, 1L))
  expect_equal(h$messages[[1]], "cpp-welcome")

  # and echoes each frame
  h$ws$send("hello-cpp")
  expect_true(ws_wait_messages(h, 2L))
  expect_equal(h$messages[[2]], "hello-cpp")

  h$ws$close()
})

test_that("dr_ws_cpp: detached backend thread streams multiple frames", {
  skip_on_os("windows")
  skip_if_not_installed("httr2")
  skip_if_not_installed("processx")
  skip_if_not_installed("websocket")
  libdir <- ensure_cpp_backend()

  port <- free_port()
  proc <- spawn_ws_cpp_server(
    list(list(kind = "ws", method = "GET", path = "/ws/stream",
              package = "drogonRtestbackend", callable = "ws_stream")),
    port, libdir)
  on.exit(stop_ws_cpp_server(proc), add = TRUE)
  wait_ready_post(port)

  h <- ws_open(port, "/ws/stream")
  # one message kicks off a detached thread that emits tok-1..tok-3;
  # this proves the conn_id handle stays valid across threads.
  h$ws$send("go")
  expect_true(ws_wait_messages(h, 3L, timeout = 10))
  expect_equal(h$messages, c("tok-1", "tok-2", "tok-3"))

  h$ws$close()
})
