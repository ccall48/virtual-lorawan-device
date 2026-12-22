//! Class C reception.
//!
//! The LoRaWAN stack we use is Class A only: it refuses frames outside its receive windows.
//! This keeps its own copy of the session, so the device can check and decrypt downlinks
//! that arrive at any other time, and acknowledge them on its next uplink.
//!
//! MAC commands in these downlinks are ignored.

use lorawan::default_crypto::DefaultFactory;
use lorawan::keys::{CryptoFactory, Mac, AES128};
use lorawan::parser::{
    DataHeader, DecryptedJoinAcceptPayload, DevNonce, EncryptedDataPayload, FRMPayload,
};
use std::fmt;

const ACK: u8 = 0x20;
const MIC_LEN: usize = 4;

pub struct Session {
    dev_addr: [u8; 4],
    nwk_skey: AES128,
    app_skey: AES128,
    /// Highest downlink counter seen so far
    fcnt_down: Option<u32>,
    /// A confirmed downlink is waiting to be acknowledged
    pub ack_due: bool,
}

#[derive(Debug, PartialEq)]
pub struct Received {
    pub fcnt: u32,
    pub fport: Option<u8>,
    pub payload: Option<Vec<u8>>,
    pub confirmed: bool,
}

impl Session {
    /// Derive the session from a join accept, as received, and the join request's DevNonce
    pub fn from_join_accept(accept: &[u8], dev_nonce: [u8; 2], app_key: [u8; 16]) -> Option<Self> {
        let app_key = AES128(app_key);
        let accept =
            DecryptedJoinAcceptPayload::new_with_factory(accept.to_vec(), &app_key, DefaultFactory)
                .ok()?;
        let dev_nonce = DevNonce::new(dev_nonce)?;
        Some(Session {
            dev_addr: accept.dev_addr().as_ref().try_into().ok()?,
            nwk_skey: accept.derive_newskey(&dev_nonce, &app_key),
            app_skey: accept.derive_appskey(&dev_nonce, &app_key),
            fcnt_down: None,
            ack_due: false,
        })
    }

    /// Check and decrypt a downlink. `None` if it is not for this session, or is a replay.
    pub fn receive(&mut self, frame: &[u8]) -> Option<Received> {
        let frame = EncryptedDataPayload::new_with_factory(frame.to_vec(), DefaultFactory).ok()?;
        if frame.is_uplink() || frame.fhdr().dev_addr().as_ref() != self.dev_addr {
            return None;
        }
        let fcnt = full_fcnt(self.fcnt_down, frame.fhdr().fcnt())?;
        let frame = frame
            .decrypt_if_mic_ok(&self.nwk_skey, &self.app_skey, fcnt)
            .ok()?;
        self.fcnt_down = Some(fcnt);
        let confirmed = frame.is_confirmed();
        self.ack_due |= confirmed;
        let payload = match frame.frm_payload() {
            Ok(FRMPayload::Data(data)) if !data.is_empty() => Some(data.to_vec()),
            _ => None,
        };
        Some(Received {
            fcnt,
            fport: frame.f_port(),
            payload,
            confirmed,
        })
    }

    /// The Class A stack accepted a downlink with this counter
    pub fn heard(&mut self, fcnt: u32) {
        self.fcnt_down = self.fcnt_down.max(Some(fcnt));
    }

    /// The acknowledgement to put on the uplink with this counter, if one is due
    pub fn ack(&self, fcnt_up: u32) -> Option<Ack> {
        self.ack_due.then_some(Ack {
            nwk_skey: self.nwk_skey,
            fcnt_up,
        })
    }
}

/// Rebuild a downlink counter from its low 16 bits. `None` once the counter is used up.
fn full_fcnt(last: Option<u32>, low: u16) -> Option<u32> {
    let Some(last) = last else {
        return Some(low.into());
    };
    let fcnt = (last & 0xFFFF_0000) | u32::from(low);
    if fcnt > last {
        Some(fcnt)
    } else {
        fcnt.checked_add(0x1_0000)
    }
}

/// An acknowledgement to add to an uplink the stack has already built
pub struct Ack {
    nwk_skey: AES128,
    fcnt_up: u32,
}

// leaves out the key
impl fmt::Debug for Ack {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ack")
            .field("fcnt_up", &self.fcnt_up)
            .finish_non_exhaustive()
    }
}

impl Ack {
    /// Set the ACK bit and recalculate the MIC. Returns whether the frame was changed: it is
    /// left alone unless it is a data uplink from this session with the expected counter.
    pub fn apply(&self, frame: &mut [u8]) -> bool {
        let valid = EncryptedDataPayload::new_with_factory(&*frame, DefaultFactory)
            .is_ok_and(|f| f.is_uplink() && f.validate_mic(&self.nwk_skey, self.fcnt_up));
        if !valid {
            return false;
        }
        frame[5] |= ACK;
        let (message, mic) = frame.split_at_mut(frame.len() - MIC_LEN);
        mic.copy_from_slice(&uplink_mic(message, &self.nwk_skey, self.fcnt_up));
        true
    }
}

fn uplink_mic(message: &[u8], key: &AES128, fcnt: u32) -> [u8; MIC_LEN] {
    // block B0 of the LoRaWAN specification; byte 5 is the direction, 0 for uplinks
    let mut b0 = [0; 16];
    b0[0] = 0x49;
    b0[6..10].copy_from_slice(&message[1..5]);
    b0[10..14].copy_from_slice(&fcnt.to_le_bytes());
    b0[15] = message.len() as u8;
    let mut mac = DefaultFactory.new_mac(key);
    mac.input(&b0);
    mac.input(message);
    let mut mic = [0; MIC_LEN];
    mic.copy_from_slice(&mac.result()[..MIC_LEN]);
    mic
}

#[cfg(test)]
mod tests {
    use super::*;
    use lorawan::creator::{DataPayloadCreator, JoinAcceptCreator};

    const NWK: AES128 = AES128([1; 16]);
    const APP: AES128 = AES128([2; 16]);
    const ADDR: [u8; 4] = [4, 3, 2, 1];

    fn session() -> Session {
        Session {
            dev_addr: ADDR,
            nwk_skey: NWK,
            app_skey: APP,
            fcnt_down: None,
            ack_due: false,
        }
    }

    fn frame(uplink: bool, confirmed: bool, fcnt: u32) -> Vec<u8> {
        let mut phy = DataPayloadCreator::new();
        phy.set_uplink(uplink)
            .set_confirmed(confirmed)
            .set_f_port(10)
            .set_dev_addr(&ADDR)
            .set_fcnt(fcnt);
        phy.build(b"hello", &[], &NWK, &APP).unwrap().to_vec()
    }

    #[test]
    fn receives_and_decrypts() {
        let mut s = session();
        let received = s.receive(&frame(false, false, 3)).unwrap();
        assert_eq!(
            received,
            Received {
                fcnt: 3,
                fport: Some(10),
                payload: Some(b"hello".to_vec()),
                confirmed: false,
            }
        );
        assert!(s.ack(0).is_none());
        assert!(s.receive(&frame(false, true, 4)).unwrap().confirmed);
        assert!(s.ack(0).is_some());
    }

    #[test]
    fn rejects_replays_and_frames_for_others() {
        let mut s = session();
        assert!(s.receive(&frame(true, false, 1)).is_none());
        assert!(s.receive(&[]).is_none());
        let mut damaged = frame(false, false, 1);
        damaged[9] ^= 1;
        assert!(s.receive(&damaged).is_none());
        let mut other = session();
        other.dev_addr = [9; 4];
        assert!(other.receive(&frame(false, false, 1)).is_none());
        // same address, different keys
        other = session();
        other.nwk_skey = AES128([7; 16]);
        assert!(other.receive(&frame(false, false, 1)).is_none());

        // none of those moved the counter
        assert!(s.receive(&frame(false, false, 1)).is_some());
        assert!(s.receive(&frame(false, false, 1)).is_none());
        // counters seen by the Class A stack count too, and never move it back
        s.heard(5);
        s.heard(2);
        assert!(s.receive(&frame(false, true, 5)).is_none());
        assert!(!s.ack_due);
        assert!(s.receive(&frame(false, false, 6)).is_some());
    }

    #[test]
    fn counter_rolls_over_16_bits() {
        let mut s = session();
        s.heard(0xFFFF);
        let received = s.receive(&frame(false, false, 0x1_0000)).unwrap();
        assert_eq!(received.fcnt, 0x1_0000);
        assert_eq!(received.payload.unwrap(), b"hello");
        assert_eq!(full_fcnt(Some(u32::MAX), 0), None);
    }

    #[test]
    fn acknowledges_on_an_uplink() {
        let mut s = session();
        s.receive(&frame(false, true, 1)).unwrap();
        let mut uplink = frame(true, false, 0x1_0007);
        // the wrong counter leaves the frame as it was
        assert!(!s.ack(7).unwrap().apply(&mut uplink));
        assert_eq!(uplink, frame(true, false, 0x1_0007));

        assert!(s.ack(0x1_0007).unwrap().apply(&mut uplink));
        let parsed = EncryptedDataPayload::new_with_factory(uplink, DefaultFactory).unwrap();
        assert!(parsed.fhdr().fctrl().ack());
        let data = parsed
            .decrypt_if_mic_ok(&NWK, &APP, 0x1_0007)
            .expect("valid MIC");
        assert_eq!(data.frm_payload().unwrap(), FRMPayload::Data(b"hello"));
    }

    #[test]
    fn derives_the_session_from_a_join() {
        let key = AES128([3; 16]);
        let mut phy = JoinAcceptCreator::with_options([0; 33], DefaultFactory).unwrap();
        phy.set_app_nonce(&[1; 3])
            .set_net_id(&[2; 3])
            .set_dev_addr(&ADDR);
        // the creator returns its whole buffer; without a CFList only 17 bytes are the frame
        let accept = phy.build(&key).unwrap()[..17].to_vec();
        let s = Session::from_join_accept(&accept, [5, 6], key.0).unwrap();
        assert_eq!(s.dev_addr, ADDR);
        assert_ne!(s.nwk_skey, s.app_skey);
        assert!(Session::from_join_accept(&accept, [5, 6], [4; 16]).is_none());
    }

    #[test]
    fn debug_output_hides_the_key() {
        let mut s = session();
        s.ack_due = true;
        assert_eq!(format!("{:?}", s.ack(9).unwrap()), "Ack { fcnt_up: 9, .. }");
    }
}
