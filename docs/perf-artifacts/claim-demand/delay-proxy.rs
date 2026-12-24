// A TCP proxy that delays each direction by <one-way microseconds>.
// Build: rustc -O delay-proxy.rs. Run: delay-proxy 500 gives a round trip of 1 ms.
use std::{
    io::{Read, Write},
    net::*,
    sync::mpsc,
    thread,
    time::*,
};
fn pipe(mut a: TcpStream, mut b: TcpStream, d: Duration) {
    let (tx, rx) = mpsc::channel::<(Instant, Vec<u8>)>();
    thread::spawn(move || {
        let mut buf = vec![0u8; 65536];
        loop {
            match a.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    if tx.send((Instant::now() + d, buf[..n].to_vec())).is_err() {
                        break;
                    }
                }
            }
        }
    });
    thread::spawn(move || {
        while let Ok((t, v)) = rx.recv() {
            let n = Instant::now();
            if t > n {
                thread::sleep(t - n)
            }
            if b.write_all(&v).is_err() {
                break;
            }
        }
        let _ = b.shutdown(Shutdown::Both);
    });
}
fn main() {
    let d = Duration::from_micros(std::env::args().nth(1).unwrap().parse().unwrap());
    let l = TcpListener::bind("127.0.0.1:55433").unwrap();
    for c in l.incoming() {
        let c = c.unwrap();
        let s = TcpStream::connect("127.0.0.1:55432").unwrap();
        c.set_nodelay(true).unwrap();
        s.set_nodelay(true).unwrap();
        pipe(c.try_clone().unwrap(), s.try_clone().unwrap(), d);
        pipe(s, c, d);
    }
}
