// Copyright 2024 RisingWave Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use base64::prelude::{BASE64_URL_SAFE_NO_PAD, Engine};
use prost::Message;
use sha2::{Digest, Sha256};

use crate::TableCatalog;
use crate::catalog::SubscriptionId;
use crate::error::{ErrorCode, Result};
use crate::session::SessionImpl;

const PREFIX: &str = "rws1_";
const MAX_TOKEN_LEN: usize = 4096;
const SCOPE_LEN: usize = 32;
const EPOCH_END: usize = SCOPE_LEN + size_of::<u64>();
const HEADER_LEN: usize = EPOCH_END + 1;

#[derive(Clone)]
pub(super) struct ResumePosition {
    pub epoch: u64,
    pub pk: Vec<u8>,
    pub op: u8,
}

/// Bind the checkpoint to this cluster, subscription and storage layout.
pub(super) fn scope(
    session: &SessionImpl,
    subscription: SubscriptionId,
    table: &TableCatalog,
) -> Result<[u8; 32]> {
    let mut digest = Sha256::new();
    digest.update(session.env().meta_client().cluster_id().as_bytes());
    digest.update(subscription.as_raw_id().to_be_bytes());
    digest.update(table.table_desc().try_to_protobuf()?.encode_to_vec());
    Ok(digest.finalize().into())
}

fn invalid_token() -> ErrorCode {
    ErrorCode::InvalidInputSyntax("invalid subscription resume token".to_owned())
}

impl ResumePosition {
    pub fn encode(&self, scope: &[u8; 32]) -> Result<String> {
        if PREFIX.len() + (HEADER_LEN + self.pk.len()).saturating_mul(4).div_ceil(3) > MAX_TOKEN_LEN
        {
            return Err(ErrorCode::InvalidInputSyntax(
                "subscription resume token exceeds 4096 bytes".to_owned(),
            )
            .into());
        }
        let mut payload = Vec::with_capacity(HEADER_LEN + self.pk.len());
        payload.extend(scope);
        payload.extend(self.epoch.to_be_bytes());
        payload.push(self.op);
        payload.extend(&self.pk);
        Ok(format!(
            "{PREFIX}{}",
            BASE64_URL_SAFE_NO_PAD.encode(payload)
        ))
    }

    pub fn decode(token: &str, scope: &[u8; 32]) -> Result<Self> {
        if token.len() > MAX_TOKEN_LEN {
            return Err(invalid_token().into());
        }
        let payload = BASE64_URL_SAFE_NO_PAD
            .decode(token.strip_prefix(PREFIX).ok_or_else(invalid_token)?)
            .map_err(|_| invalid_token())?;
        let Some((header, pk)) = payload.split_at_checked(HEADER_LEN) else {
            return Err(invalid_token().into());
        };
        let op = header[EPOCH_END];
        if op > 1 {
            return Err(invalid_token().into());
        }
        if &header[..SCOPE_LEN] != scope {
            return Err(ErrorCode::InvalidInputSyntax(
                "resume token belongs to a different subscription or table layout".to_owned(),
            )
            .into());
        }
        Ok(Self {
            epoch: u64::from_be_bytes(header[SCOPE_LEN..EPOCH_END].try_into().unwrap()),
            pk: pk.to_vec(),
            op,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resume_token_round_trips_a_variable_length_pk() {
        let scope = [7; 32];
        let position = ResumePosition {
            epoch: u64::MAX,
            pk: vec![0, 0xff, 0, 17],
            op: 1,
        };
        let token = position.encode(&scope).unwrap();
        let decoded = ResumePosition::decode(&token, &scope).unwrap();
        assert_eq!(decoded.epoch, position.epoch);
        assert_eq!(decoded.pk, position.pk);
        assert_eq!(decoded.op, position.op);
        assert!(ResumePosition::decode(&token, &[8; 32]).is_err());
        assert!(ResumePosition::decode("rws1_AA", &scope).is_err());
    }

    #[test]
    fn rejects_token_above_the_wire_size_limit() {
        let mut position = ResumePosition {
            epoch: 1,
            pk: vec![0; 3027],
            op: 0,
        };
        assert_eq!(position.encode(&[0; 32]).unwrap().len(), MAX_TOKEN_LEN);
        position.pk.push(0);
        assert!(position.encode(&[0; 32]).is_err());
    }
}
