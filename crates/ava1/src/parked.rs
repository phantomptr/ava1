//! The caller's unfinished uploads on a node (SPEC.md §7.1.2): `job.parked` lists them from the
//! node's job directories and `job.discard` deletes one. Both are plain RPCs that a client sends only
//! when its user asks; nothing in a transfer calls them.
//!
//! A job listed here is taken up again with an upload `JobOpen` under the same `job_id`, root and
//! flags. To take it up from another copy of the source, compare [`Manifest::shape`] with
//! [`ParkedJob::shape`](crate::gen::ParkedJob) first, then open it under `POLICY_VERIFY` with
//! `JF_REVERIFY` (SPEC.md §11.5): the node keeps only the progress that matches the new source.
//!
//! [`Manifest::shape`]: crate::manifest::Manifest::shape

use crate::error::Ava1Error;
use crate::gen::{self, JobParkedList, JobParkedResult, JobRef, ParkedJob};
use crate::session::Session;
use crate::wire::Message;

/// The most pages [`list`] reads (64 jobs each): a node keeps a job directory for 7 days, so a
/// caller with more unfinished uploads than this sees the newest ones.
const MAX_PAGES: u32 = 64;

/// Whether the node serves `job.parked`, `job.discard` and `JF_REVERIFY`.
pub fn supported(s: &Session) -> bool {
    s.peer_caps() & gen::CAP_JOB_RECOVERY != 0
}

/// Every unfinished upload this device opened on the node, newest first. `Ok(None)` when the node
/// does not advertise `CAP_JOB_RECOVERY` (an older node; nothing is sent).
pub async fn list(s: &Session) -> Result<Option<Vec<ParkedJob>>, Ava1Error> {
    if !supported(s) {
        return Ok(None);
    }
    let mut out: Vec<ParkedJob> = Vec::new();
    for _ in 0..MAX_PAGES {
        let q = JobParkedList {
            offset: out.len() as u32,
            limit: 64,
        };
        let r = s.rpc(gen::METHOD_JOB_PARKED, &q.to_bytes()?).await?;
        if r.status != gen::STATUS_OK {
            return Err(Ava1Error::Refused {
                code: r.status,
                message: String::from_utf8_lossy(&r.body).into_owned(),
            });
        }
        let page = JobParkedResult::decode(&r.body)?;
        let n = page.jobs.len();
        out.extend(page.jobs);
        if n == 0 || out.len() as u32 >= page.total {
            break;
        }
    }
    // A job that finished between two pages may shift the next page by one: never list one twice.
    let mut seen = std::collections::HashSet::new();
    out.retain(|j| seen.insert(j.job_id));
    Ok(Some(out))
}

/// Deletes one of this device's unfinished uploads on the node, with the partial files it wrote.
/// A refusal is [`Ava1Error::Refused`]: `ERR_UNKNOWN_JOB` (not this device's, or gone), `ERR_BUSY`
/// (a session is sending it).
pub async fn discard(s: &Session, job_id: [u8; 16]) -> Result<(), Ava1Error> {
    let r = s
        .rpc(gen::METHOD_JOB_DISCARD, &JobRef { job_id }.to_bytes()?)
        .await?;
    if r.status != gen::STATUS_OK {
        return Err(Ava1Error::Refused {
            code: r.status,
            message: String::from_utf8_lossy(&r.body).into_owned(),
        });
    }
    Ok(())
}
