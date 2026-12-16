//! Same 5-event request pipeline under three execution models. See README in the report.
use bytes::Bytes;
use http_body_util::Full;
use hyper::{Request, Response, body::Incoming, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use sec::{Components, Mut, Orchestrator, Result as SecResult, SharedComponents, World, orchestrator};
use std::{env, hint::black_box, net::TcpListener as StdListener, rc::Rc, sync::Arc, thread};

#[derive(Clone, Copy, PartialEq, Debug)]
enum Phase { Route, Access, Balance, Response, Log }
const PHASES: [Phase; 5] = [Phase::Route, Phase::Access, Phase::Balance, Phase::Response, Phase::Log];

/// Per-request state each phase handler mutates.
struct Exchange { state: u64 }

/// Small, identical CPU work per handler (64 xorshift rounds), like a light gateway step.
async fn step(mut exchange: Mut<'_, Exchange>) -> SecResult<()> {
    let mut n = black_box(exchange.state | 1);
    for _ in 0..64 { n ^= n << 13; n ^= n >> 7; n ^= n << 17; }
    exchange.state = n;
    Ok(())
}

macro_rules! schedule {
    () => {
        orchestrator! {
            on Phase::Route { async step; }
            on Phase::Access { async step; }
            on Phase::Balance { async step; }
            on Phase::Response { async step; }
            on Phase::Log { async step; }
        }
    };
}

const BODY: &[u8] = &[b'x'; 256];

fn respond(state: u64) -> Response<Full<Bytes>> {
    black_box(state);
    Response::new(Full::new(Bytes::from_static(BODY)))
}

fn listener(addr: &str) -> StdListener {
    let l = StdListener::bind(addr).expect("bind");
    l.set_nonblocking(true).unwrap();
    l
}

/// Vanguard's model: W threads, each with a current-thread runtime, its own local SEC,
/// and the connections it accepts. Zero cross-thread hops.
fn local(addr: &str, workers: usize) {
    let socket = listener(addr);
    let handles: Vec<_> = (0..workers).map(|i| {
        let socket = socket.try_clone().unwrap();
        thread::Builder::new().name(format!("local-{i}")).spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            tokio::task::LocalSet::new().block_on(&rt, async move {
                let sec = Rc::new(Orchestrator::new(schedule!()).unwrap());
                let world = Rc::new(World::default());
                let socket = tokio::net::TcpListener::from_std(socket).unwrap();
                loop {
                    let Ok((stream, _)) = socket.accept().await else { continue };
                    stream.set_nodelay(true).ok();
                    let (sec, world) = (sec.clone(), world.clone());
                    tokio::task::spawn_local(async move {
                        let service = service_fn(move |_req: Request<Incoming>| {
                            let (sec, world) = (sec.clone(), world.clone());
                            async move {
                                let mut entity = Components::default();
                                entity.insert(Exchange { state: 7 });
                                for phase in PHASES { sec.dispatch(&phase, &mut entity, &world).await.unwrap(); }
                                let state = entity.read::<Exchange>().unwrap().state;
                                Ok::<_, std::convert::Infallible>(respond(state))
                            }
                        });
                        let _ = http1::Builder::new().serve_connection(TokioIo::new(stream), service).await;
                    });
                }
            });
        }).unwrap()
    }).collect();
    for h in handles { h.join().unwrap(); }
}

async fn shared_request(sec: &Orchestrator<sec::Threaded>) -> u64 {
    let mut entity = SharedComponents::default();
    entity.insert(Exchange { state: 7 });
    let entity = Arc::new(entity);
    for phase in PHASES { sec.dispatch(&phase, &entity).await.unwrap(); }
    entity.read::<Exchange>().await.unwrap().state
}

/// Osant's model with SEC owning every core: N SEC threads run the connections
/// (pinned with `run_local`) and the handlers.
fn sec_owned(addr: &str, threads: usize) {
    let sec = Arc::new(Orchestrator::with_threads(schedule!(), threads).unwrap());
    let socket = listener(addr);
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async move {
        let socket = tokio::net::TcpListener::from_std(socket).unwrap();
        loop {
            let Ok((stream, _)) = socket.accept().await else { continue };
            stream.set_nodelay(true).ok();
            let stream = stream.into_std().unwrap();
            let sec2 = sec.clone();
            let sec = sec.clone();
            tokio::spawn(async move {
                let _ = sec2.run_local(move || async move {
                    let stream = tokio::net::TcpStream::from_std(stream).unwrap();
                    let service = service_fn(move |_req: Request<Incoming>| {
                        let sec = sec.clone();
                        async move { Ok::<_, std::convert::Infallible>(respond(shared_request(&sec).await)) }
                    });
                    let _ = http1::Builder::new().serve_connection(TokioIo::new(stream), service).await;
                }).await;
            });
        }
    });
}

/// Osant's caller-to-executor shape: W Tokio I/O threads, each event dispatched to N SEC threads.
fn hop(addr: &str, io: usize, threads: usize) {
    let sec = Arc::new(Orchestrator::with_threads(schedule!(), threads).unwrap());
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(io).enable_all().build().unwrap();
    let socket = listener(addr);
    rt.block_on(async move {
        let socket = tokio::net::TcpListener::from_std(socket).unwrap();
        loop {
            let Ok((stream, _)) = socket.accept().await else { continue };
            stream.set_nodelay(true).ok();
            let sec = sec.clone();
            tokio::spawn(async move {
                let service = service_fn(move |_req: Request<Incoming>| {
                    let sec = sec.clone();
                    async move { Ok::<_, std::convert::Infallible>(respond(shared_request(&sec).await)) }
                });
                let _ = http1::Builder::new().serve_connection(TokioIo::new(stream), service).await;
            });
        }
    });
}

fn main() {
    let args: Vec<String> = env::args().collect();
    let addr = "127.0.0.1:19400";
    let n = |i: usize| args.get(i).and_then(|v| v.parse().ok()).unwrap_or(1);
    match args.get(1).map(String::as_str) {
        Some("local") => local(addr, n(2)),
        Some("sec") => sec_owned(addr, n(2)),
        Some("hop") => hop(addr, n(2), n(3)),
        _ => eprintln!("usage: secmodel local W | sec N | hop W N"),
    }
}
