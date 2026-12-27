//! Optional admission of received messages against an application-owned memory limit.

use std::{
    convert::TryFrom,
    fmt,
    io::{self, Cursor, Read},
};

use super::{
    frame::{coding::OpCode, Frame, FrameHeader},
    Message,
};
use crate::{
    error::{CapacityError, ProtocolError},
    Result,
};

/// Holds a reservation until the allocation it covers is dropped.
pub struct ReceiveAllocation {
    _reservation: Box<dyn Send + Sync>,
}

impl ReceiveAllocation {
    /// Tie an application's reservation to the lifetime of the receive allocation.
    pub fn new(reservation: impl Send + Sync + 'static) -> Self {
        Self { _reservation: Box::new(reservation) }
    }
}

impl fmt::Debug for ReceiveAllocation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ReceiveAllocation")
    }
}

/// Reservations for a frame's payload and any allocation for assembling the message.
#[derive(Default)]
pub struct ReceiveAllocations {
    /// Covers the new frame's payload buffer.
    pub frame: Option<ReceiveAllocation>,
    /// Covers the new assembly buffer. An existing assembly retains its own reservation
    /// until the new buffer replaces it.
    pub message: Option<ReceiveAllocation>,
}

impl fmt::Debug for ReceiveAllocations {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReceiveAllocations")
            .field("frame", &self.frame.is_some())
            .field("message", &self.message.is_some())
            .finish()
    }
}

/// An application policy for admitting receive allocations.
pub trait ReceiveBudget {
    /// Reserve for the requested frame and assembly buffers before either is allocated.
    ///
    /// Return `WouldBlock` to suspend the read after its header. The caller can retry
    /// when its budget changes. A zero size needs no reservation.
    fn reserve(&mut self, frame: usize, message: usize) -> io::Result<ReceiveAllocations>;
}

/// A received message and the reservation for its retained backing allocation.
#[derive(Debug)]
pub struct ReceivedMessage {
    pub(super) message: Message,
    pub(super) allocation: Option<ReceiveAllocation>,
}

impl ReceivedMessage {
    pub(super) fn unaccounted(message: Message) -> Self {
        Self { message, allocation: None }
    }

    /// Take the message and its reservation. Keep the reservation as long as the message
    /// allocation remains in use.
    pub fn into_parts(self) -> (Message, Option<ReceiveAllocation>) {
        (self.message, self.allocation)
    }
}

#[derive(Debug, Default)]
pub(super) struct Reader {
    header_bytes: [u8; FrameHeader::MAX_SIZE],
    header_read: usize,
    header: Option<(FrameHeader, usize)>,
    payload: Option<Payload>,
}

#[derive(Debug)]
struct Payload {
    bytes: Vec<u8>,
    read: usize,
    assembly_capacity: usize,
    allocations: ReceiveAllocations,
}

pub(super) struct ReceivedFrame {
    pub frame: Frame,
    pub assembly_capacity: usize,
    pub allocations: ReceiveAllocations,
}

impl Reader {
    pub(super) fn frame(
        &mut self,
        stream: &mut impl Read,
        frame_limit: usize,
        budget: &mut dyn ReceiveBudget,
        assembly_size: impl FnOnce(&FrameHeader, usize) -> Result<usize>,
    ) -> Result<Option<ReceivedFrame>> {
        if self.header.is_none() && !self.read_header(stream, frame_limit)? {
            return Ok(None);
        }
        let (header, size) = self.header.as_ref().expect("the frame header was read");
        if self.payload.is_none() {
            let (assembly_capacity, allocations) = match header.opcode {
                OpCode::Data(_) => {
                    let capacity = assembly_size(header, *size)?;
                    (capacity, budget.reserve(*size, capacity)?)
                }
                OpCode::Control(_) => (0, ReceiveAllocations::default()),
            };
            self.payload =
                Some(Payload { bytes: vec![0; *size], read: 0, assembly_capacity, allocations });
        }
        let payload = self.payload.as_mut().expect("the frame payload was allocated");
        if !read_to(stream, &mut payload.bytes, &mut payload.read)? {
            return Ok(None);
        }

        let (header, _) = self.header.take().expect("the frame header was read");
        let payload = self.payload.take().expect("the frame payload was read");
        self.header_read = 0;
        Ok(Some(ReceivedFrame {
            frame: Frame::from_payload(header, payload.bytes),
            assembly_capacity: payload.assembly_capacity,
            allocations: payload.allocations,
        }))
    }

    fn read_header(&mut self, stream: &mut impl Read, frame_limit: usize) -> Result<bool> {
        if !read_to(stream, &mut self.header_bytes[..2], &mut self.header_read)? {
            return Ok(false);
        }
        let size = FrameHeader::input_size(self.header_bytes[1]);
        if !read_to(stream, &mut self.header_bytes[..size], &mut self.header_read)? {
            return Ok(false);
        }
        let (header, payload_size) =
            FrameHeader::parse(&mut Cursor::new(&self.header_bytes[..size]))?
                .expect("the complete frame header was read");
        let payload_size = usize::try_from(payload_size).map_err(|_| {
            CapacityError::MessageTooLong { size: usize::MAX, max_size: frame_limit }
        })?;
        if payload_size > frame_limit {
            return Err(CapacityError::MessageTooLong {
                size: payload_size,
                max_size: frame_limit,
            }
            .into());
        }
        if matches!(header.opcode, OpCode::Control(_)) {
            if !header.is_final {
                return Err(ProtocolError::FragmentedControlFrame.into());
            }
            if payload_size > 125 {
                return Err(ProtocolError::ControlFrameTooBig.into());
            }
        }
        self.header = Some((header, payload_size));
        Ok(true)
    }
}

/// A `WouldBlock` preserves the progress already read into the destination.
fn read_to(stream: &mut impl Read, target: &mut [u8], read: &mut usize) -> io::Result<bool> {
    while *read < target.len() {
        match stream.read(&mut target[*read..]) {
            Ok(0) => return Ok(false),
            Ok(count) => *read += count,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(true)
}
