use std::{
    io::{self, Cursor, Read, Write},
    sync::{Arc, Mutex},
};

use tungstenite::{
    protocol::{
        frame::{
            coding::{Data, OpCode},
            Frame, FrameHeader,
        },
        ReceiveAllocation, ReceiveAllocations, ReceiveBudget, Role, WebSocketContext,
    },
    Error, Message,
};

#[derive(Default)]
struct Budget {
    waiting: bool,
    held: Arc<Mutex<usize>>,
    requests: Vec<(usize, usize)>,
}

struct Lease {
    held: Arc<Mutex<usize>>,
    size: usize,
}

impl Drop for Lease {
    fn drop(&mut self) {
        *self.held.lock().unwrap() -= self.size;
    }
}

impl ReceiveBudget for Budget {
    fn reserve(&mut self, frame: usize, message: usize) -> io::Result<ReceiveAllocations> {
        self.requests.push((frame, message));
        if self.waiting {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let make = |size| {
            if size == 0 {
                return None;
            }
            *self.held.lock().unwrap() += size;
            Some(ReceiveAllocation::new(Lease { held: self.held.clone(), size }))
        };
        Ok(ReceiveAllocations { frame: make(frame), message: make(message) })
    }
}

#[derive(Default)]
struct Peer {
    incoming: Cursor<Vec<u8>>,
    outgoing: Vec<u8>,
}

impl Read for Peer {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.incoming.read(buffer)
    }
}

impl Write for Peer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.outgoing.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn data(peer: &mut Peer, kind: Data, is_final: bool, payload: &[u8]) {
    let header = FrameHeader { is_final, opcode: OpCode::Data(kind), ..FrameHeader::default() };
    Frame::from_payload(header, payload.to_vec()).format(peer.incoming.get_mut()).unwrap();
}

#[test]
fn waits_after_the_header_and_keeps_the_lease_with_the_message() {
    let mut peer = Peer::default();
    data(&mut peer, Data::Binary, true, b"payload");
    let mut context = WebSocketContext::new(Role::Client, None);
    let mut budget = Budget { waiting: true, ..Budget::default() };

    let waiting = context.read_with_budget(&mut peer, &mut budget).unwrap_err();
    assert!(matches!(waiting, Error::Io(error) if error.kind() == io::ErrorKind::WouldBlock));
    assert_eq!(peer.incoming.position(), 2, "only the header may be read");
    assert_eq!(*budget.held.lock().unwrap(), 0);

    budget.waiting = false;
    let (message, lease) = context.read_with_budget(&mut peer, &mut budget).unwrap().into_parts();
    assert_eq!(message, Message::Binary(b"payload".to_vec()));
    assert_eq!(*budget.held.lock().unwrap(), 7);
    drop(message);
    drop(lease);
    assert_eq!(*budget.held.lock().unwrap(), 0);
}

#[test]
fn fragmented_text_keeps_its_charge_across_a_control_frame() {
    let mut peer = Peer::default();
    data(&mut peer, Data::Text, false, &[0xe2, 0x82]);
    Frame::ping(vec![9]).format(peer.incoming.get_mut()).unwrap();
    data(&mut peer, Data::Continue, true, &[0xac]);
    let mut context = WebSocketContext::new(Role::Client, None);
    let mut budget = Budget::default();

    let (ping, lease) = context.read_with_budget(&mut peer, &mut budget).unwrap().into_parts();
    assert_eq!(ping, Message::Ping(vec![9]));
    assert!(lease.is_none());
    let held = *budget.held.lock().unwrap();
    assert!(held >= 2);

    budget.waiting = true;
    let waiting = context.read_with_budget(&mut peer, &mut budget).unwrap_err();
    assert!(matches!(waiting, Error::Io(error) if error.kind() == io::ErrorKind::WouldBlock));
    assert_eq!(*budget.held.lock().unwrap(), held);
    budget.waiting = false;

    let (message, lease) = context.read_with_budget(&mut peer, &mut budget).unwrap().into_parts();
    assert_eq!(message, Message::Text("€".to_owned()));
    assert!(*budget.held.lock().unwrap() >= 3);
    drop(message);
    drop(lease);
    assert_eq!(*budget.held.lock().unwrap(), 0);
}

#[test]
fn a_disconnect_returns_the_charge_for_a_partial_frame() {
    let mut peer = Peer::default();
    data(&mut peer, Data::Binary, true, b"payload");
    peer.incoming.get_mut().truncate(5);
    let mut context = WebSocketContext::new(Role::Client, None);
    let mut budget = Budget::default();

    assert!(matches!(context.read_with_budget(&mut peer, &mut budget), Err(Error::Protocol(_))));
    assert_eq!(budget.requests, [(7, 0)]);
    assert_eq!(*budget.held.lock().unwrap(), 0);
}
