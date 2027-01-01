//! Every short history of two jobs that write to one folder. One of them stops on its way, fails at its last step or ends; then
//! the other one does, the source changes, or the user deletes or makes folders. Whichever job ends well after that has all
//! its files there, and its own.
use super::*;

#[derive(Clone, Copy, PartialEq, Debug)]
enum Event {
    /// A job gets all its files but one, and its session ends.
    Stops(usize),
    /// It gets all files, and its last step fails.
    Fails(usize),
    /// It runs to its end, whatever that is.
    Ends(usize),
    /// The first job's source changes: a file comes before all others, and one has new contents.
    SourceChanges,
    /// The user deletes `got.ava-part`.
    PartDeleted,
    /// The user deletes `got`.
    Deleted,
    /// The user makes `got`.
    Made,
}
use Event::*;

/// The files of a job's source: names, contents (all of one length) and times.
fn source(job: usize, changed: bool) -> Vec<(&'static str, String, u64)> {
    let file = |name, version| {
        let time = 1_700_000_000 + 100_000 * job as u64 + 1000 * version;
        (name, format!("job {job}, version {version}"), time)
    };
    let second = file("f1", u64::from(changed));
    let mut files = vec![file("f0", 0), second, file("f2", 0)];
    if changed {
        files.insert(0, file("a-new-one", 1));
    }
    files
}

/// What goes wrong in this history, if anything does.
async fn run_through(d: &Path, events: &[Event]) -> Option<String> {
    let (root, jobs) = (d.join("got"), d.join("jobs"));
    let mut changed = [false; 2];
    // A job that has ended well with a list: the files of it are their owner's from then on.
    let mut ended: Vec<(usize, bool)> = Vec::new();
    for &event in events {
        let job = match event {
            Stops(job) | Fails(job) | Ends(job) => job,
            SourceChanges => {
                changed[0] = !changed[0];
                continue;
            }
            PartDeleted | Deleted => {
                let gone = match event {
                    Deleted => root.clone(),
                    _ => d.join("got.ava-part"),
                };
                let _ = std::fs::remove_dir_all(gone);
                continue;
            }
            Made => {
                let _ = std::fs::create_dir(&root);
                continue;
            }
        };
        let files = source(job, changed[job]);
        let bytes: Vec<&[u8]> = files.iter().map(|f| f.1.as_bytes()).collect();
        let listed: Vec<_> = files.iter().zip(&bytes).map(|(f, b)| (f.0, *b)).collect();
        let mut m = named(&listed);
        (m.entries.iter_mut().zip(&files)).for_each(|(e, f)| e.mtime = f.2);
        let fails = matches!(event, Fails(_));
        let sink = Watched::new(plain(&root), move |s| match s {
            Step::Finish if fails => Err(io::ErrorKind::StorageFull.into()),
            _ => Ok(()),
        });
        let mut a = Attempt::new([A, B][job], &m, sink, &jobs);
        // A job with nothing left to get ends whatever the event says.
        let had = Had::of(&a.until().await).files;
        let mut wants: Vec<u32> = (0..files.len() as u32)
            .filter(|id| !had.contains(id))
            .collect();
        let stops = matches!(event, Stops(_)) && wants.pop().is_some();
        for id in &wants {
            a.small(&[(*id, bytes[*id as usize])]).await;
        }
        if stops {
            a.durable(&wants, 0).await;
            a.dropped().await;
            continue;
        }
        let dir = a.dir.clone();
        let r = a.end().await;
        idle(&dir).await;
        if r.is_ok() && !ended.contains(&(job, changed[job])) {
            ended.push((job, changed[job]));
            for (name, body, _) in &files {
                let is = std::fs::read_to_string(root.join(name));
                if !is.as_ref().is_ok_and(|is| is == body) {
                    return Some(format!("{event:?}: {name} should be {body:?}, is {is:?}"));
                }
            }
        }
    }
    None
}

/// `AVA1_HISTORY_EVENTS` (default 2): so many events between the first one and the end. Three take half a minute.
#[test]
fn two_jobs_for_one_folder_never_take_each_others_files() {
    let between = std::env::var("AVA1_HISTORY_EVENTS").map_or(2, |v| v.parse().unwrap());
    let events = [
        Stops(1),
        Fails(1),
        Ends(1),
        SourceChanges,
        PartDeleted,
        Deleted,
        Made,
    ];
    let mut middles: Vec<Vec<Event>> = vec![vec![]];
    let mut longest = 0;
    for _ in 0..between {
        for i in std::mem::replace(&mut longest, middles.len())..middles.len() {
            let longer = events.map(|e| [&middles[i][..], &[e]].concat());
            middles.extend(longer);
        }
    }
    let mut all = Vec::new();
    for first in [Stops(0), Fails(0), Ends(0)] {
        for middle in &middles {
            all.push([&[first], &middle[..], &[Ends(0), Ends(1)]].concat());
        }
    }
    let (next, wrong) = (std::sync::atomic::AtomicUsize::new(0), Mutex::new(vec![]));
    // Most of the time they wait for the next batch.
    std::thread::scope(|s| {
        for _ in 0..32 {
            s.spawn(|| {
                let mut rt = tokio::runtime::Builder::new_current_thread();
                let rt = rt.enable_all().build().unwrap();
                while let Some(events) = all.get(next.fetch_add(1, Ordering::SeqCst)) {
                    let d = dir(&format!("history-{:?}", std::thread::current().id()));
                    if let Some(why) = rt.block_on(run_through(&d, events)) {
                        wrong.lock().unwrap().push(format!("{events:?}: {why}"));
                    }
                }
            });
        }
    });
    let mut wrong = wrong.into_inner().unwrap();
    wrong.sort_by_key(String::len);
    let n = wrong.len();
    wrong.truncate(5);
    assert!(n == 0, "{n} of {}: {wrong:#?}", all.len());
}

/// A job goes into a folder that was there, and stops on its way. The user deletes that folder and downloads another version, as a
/// new one. Taken up again, the first job finds "its" files there, by their names.
#[tokio::test]
async fn a_job_whose_folder_was_replaced_takes_none_of_the_files_in_it() {
    let d = dir("replaced");
    let (root, jobs) = (d.join("got"), d.join("jobs"));
    std::fs::create_dir(&root).unwrap();
    let m = named(&[("a.txt", b"one"), ("b.txt", b"one")]);
    let mut a = Attempt::new(A, &m, plain(&root), &jobs);
    a.small(&[(0, b"one")]).await;
    a.durable(&[0], 0).await;
    a.dropped().await;
    std::fs::remove_dir_all(&root).unwrap();
    let mut b = Attempt::new(B, &m, plain(&root), &jobs);
    b.serve(&[b"two", b"two"]).await;
    b.end().await.unwrap();
    let mut a = Attempt::new(A, &m, plain(&root), &jobs);
    let had = a.serve(&[b"one", b"one"]).await;
    a.end().await.unwrap();
    assert_eq!(text(root.join("a.txt")), "one");
    assert_eq!(had, NOTHING);
}
