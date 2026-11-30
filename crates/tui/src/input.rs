#[cfg(unix)]
use std::{
    io,
    os::fd::AsFd,
    task::{Context, Poll},
};

#[cfg(unix)]
use nanocode_executor::signal::unix::{Signal, SignalKind, signal};
#[cfg(unix)]
use nanocode_executor::{Direction, Source};

#[cfg(unix)]
use crate::terminal;

#[cfg(windows)]
mod console;
mod event;
mod parse;

#[cfg(windows)]
pub use console::EventStream;

pub use event::{
    Event, KeyCode, KeyEvent, KeyEventKind, KeyEventState, KeyModifiers, MediaKeyCode,
    ModifierKeyCode, MouseButton, MouseEvent, MouseEventKind,
};

#[cfg(unix)]
const TTY_BUFFER_BYTES: usize = 1_024;

#[cfg(unix)]
pub struct EventStream {
    input: Source<terminal::Tty>,
    resize: Signal,
    sigtstp: Signal,
    sigcont: Signal,
    parser: parse::Parser,
    bytes: Box<[u8; TTY_BUFFER_BYTES]>,
}

#[cfg(unix)]
impl EventStream {
    pub fn new() -> io::Result<Self> {
        Ok(Self {
            input: Source::new(terminal::tty()?)?,
            resize: signal(SignalKind::window_change())?,
            sigtstp: signal(SignalKind::from_raw(nanocode_sys::libc::SIGTSTP))?,
            sigcont: signal(SignalKind::from_raw(nanocode_sys::libc::SIGCONT))?,
            parser: parse::Parser::default(),
            bytes: Box::new([0; TTY_BUFFER_BYTES]),
        })
    }

    pub async fn next(&mut self) -> Option<io::Result<Event>> {
        std::future::poll_fn(|context| self.poll_next(context)).await
    }

    pub fn poll_next(&mut self, context: &mut Context<'_>) -> Poll<Option<io::Result<Event>>> {
        loop {
            if let Poll::Ready(event) = self.poll_job_control_signals(context) {
                return Poll::Ready(Some(event));
            }
            if let Some(event) = self.parser.next_event() {
                return Poll::Ready(Some(Ok(event)));
            }
            match self.input.poll_ready(context, Direction::Read) {
                Poll::Ready(ready) => {
                    let fd = self.input.get_ref().as_fd();
                    match terminal::readable_now(fd) {
                        Ok(true) => {}
                        Ok(false) => {
                            self.input.clear(ready);
                            continue;
                        }
                        Err(error) => return Poll::Ready(Some(Err(error))),
                    }
                    match nanocode_sys::unix::read(fd, &mut self.bytes[..]) {
                        Ok(0) => return Poll::Ready(None),
                        Ok(count) => {
                            let more = count == TTY_BUFFER_BYTES;
                            self.parser.advance(&self.bytes[..count], more);
                            if !more {
                                self.input.clear(ready);
                            }
                        }
                        Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                            self.input.clear(ready);
                        }
                        Err(error) => return Poll::Ready(Some(Err(error))),
                    }
                    continue;
                }
                Poll::Pending => {}
            }
            if self.resize.poll_recv(context).is_ready() {
                return Poll::Ready(Some(resize_event()));
            }
            return Poll::Pending;
        }
    }

    fn poll_job_control_signals(&mut self, context: &mut Context<'_>) -> Poll<io::Result<Event>> {
        if self.sigtstp.poll_recv(context).is_ready() {
            let suspended = terminal::suspend_process();
            let _ = self.sigcont.poll_recv(context);
            return Poll::Ready(suspended.and_then(|()| resize_event()));
        }
        if self.sigcont.poll_recv(context).is_ready() {
            return Poll::Ready(terminal::reset_terminal_modes().and_then(|()| resize_event()));
        }
        Poll::Pending
    }
}

#[cfg(unix)]
fn resize_event() -> io::Result<Event> {
    terminal::size().map(|(columns, rows)| Event::Resize(columns, rows))
}
