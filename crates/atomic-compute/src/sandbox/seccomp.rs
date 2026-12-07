//! Seccomp-BPF filter for the Python subprocess (Linux only at run time).
//!
//! The filter is built here as plain bytes so it can be unit-tested on any platform, then
//! handed to the Python runner, which installs it with `prctl(PR_SET_SECCOMP)` after its own
//! start-up and imports but before the agent's code runs. (It cannot be installed in
//! `pre_exec`: the filter denies `execve`, and the interpreter has not been exec'd yet.)
//!
//! Denied with `EPERM`: creating or using sockets, `execve`/`execveat`, `ptrace`,
//! cross-process memory access, and `io_uring` (which can open sockets and files behind the
//! filter's back). A syscall made under a different architecture ABI kills the process.
//!
//! Supported architectures: x86_64 and aarch64. On any other architecture [`filter_hex`]
//! returns `None` and no filter is installed.

const BPF_LD_W_ABS: u16 = 0x20;
const BPF_JEQ_K: u16 = 0x15;
const BPF_RET_K: u16 = 0x06;

const SECCOMP_RET_ALLOW: u32 = 0x7fff_0000;
const SECCOMP_RET_ERRNO: u32 = 0x0005_0000;
const SECCOMP_RET_KILL_PROCESS: u32 = 0x8000_0000;
const EPERM: u32 = 1;

/// Offsets into `struct seccomp_data`.
const OFFSET_NR: u32 = 0;
const OFFSET_ARCH: u32 = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Arch {
    X86_64,
    Aarch64,
}

impl Arch {
    const fn audit(self) -> u32 {
        match self {
            Self::X86_64 => 0xC000_003E,
            Self::Aarch64 => 0xC000_00B7,
        }
    }

    /// Syscall numbers to deny.
    const fn denied(self) -> &'static [u32] {
        match self {
            // socket, connect, accept, bind, listen, socketpair, execve, ptrace,
            // process_vm_readv, process_vm_writev, accept4, execveat, io_uring_setup
            Self::X86_64 => &[41, 42, 43, 49, 50, 53, 59, 101, 310, 311, 288, 322, 425],
            // socket, socketpair, bind, listen, accept, connect, execve, ptrace,
            // process_vm_readv, process_vm_writev, accept4, execveat, io_uring_setup
            Self::Aarch64 => &[
                198, 199, 200, 201, 202, 203, 221, 117, 270, 271, 242, 281, 425,
            ],
        }
    }
}

fn insn(code: u16, jt: u8, jf: u8, k: u32) -> [u8; 8] {
    let mut out = [0u8; 8];
    out[0..2].copy_from_slice(&code.to_ne_bytes());
    out[2] = jt;
    out[3] = jf;
    out[4..8].copy_from_slice(&k.to_ne_bytes());
    out
}

/// The filter program for `arch` as a flat array of `struct sock_filter` (8 bytes each).
pub(crate) fn program(arch: Arch) -> Vec<u8> {
    let denied = arch.denied();
    let mut out = Vec::with_capacity((denied.len() + 6) * 8);
    // 0: load arch; 1: if arch matches skip the kill; 2: kill
    out.extend(insn(BPF_LD_W_ABS, 0, 0, OFFSET_ARCH));
    out.extend(insn(BPF_JEQ_K, 1, 0, arch.audit()));
    out.extend(insn(BPF_RET_K, 0, 0, SECCOMP_RET_KILL_PROCESS));
    out.extend(insn(BPF_LD_W_ABS, 0, 0, OFFSET_NR));
    let n = denied.len();
    for (i, nr) in denied.iter().enumerate() {
        // On match, jump forward over the remaining checks and the ALLOW to the DENY return.
        let to_deny = (n - i) as u8;
        out.extend(insn(BPF_JEQ_K, to_deny, 0, *nr));
    }
    out.extend(insn(BPF_RET_K, 0, 0, SECCOMP_RET_ALLOW));
    out.extend(insn(BPF_RET_K, 0, 0, SECCOMP_RET_ERRNO | EPERM));
    out
}

pub(crate) fn current_arch() -> Option<Arch> {
    if cfg!(target_arch = "x86_64") {
        Some(Arch::X86_64)
    } else if cfg!(target_arch = "aarch64") {
        Some(Arch::Aarch64)
    } else {
        None
    }
}

/// Hex-encoded filter for the host architecture, when supported.
pub(crate) fn filter_hex() -> Option<String> {
    use std::fmt::Write;
    let bytes = program(current_arch()?);
    let mut hex = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(hex, "{b:02x}");
    }
    Some(hex)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode(prog: &[u8]) -> Vec<(u16, u8, u8, u32)> {
        prog.chunks(8)
            .map(|c| {
                (
                    u16::from_ne_bytes([c[0], c[1]]),
                    c[2],
                    c[3],
                    u32::from_ne_bytes([c[4], c[5], c[6], c[7]]),
                )
            })
            .collect()
    }

    #[test]
    fn test_jump_targets() {
        for arch in [Arch::X86_64, Arch::Aarch64] {
            let insns = decode(&program(arch));
            let last = insns.len() - 1;
            assert_eq!(insns[last].3, SECCOMP_RET_ERRNO | EPERM);
            assert_eq!(insns[last - 1].3, SECCOMP_RET_ALLOW);
            for (i, (code, jt, _, _)) in insns.iter().enumerate().skip(4) {
                if *code == BPF_JEQ_K {
                    assert_eq!(i + 1 + *jt as usize, last, "check {i} must land on DENY");
                }
            }
        }
    }

    #[test]
    fn test_arch_kill() {
        let insns = decode(&program(Arch::X86_64));
        assert_eq!(insns[1].3, 0xC000_003E);
        assert_eq!(insns[2].3, SECCOMP_RET_KILL_PROCESS);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_numbers_match_libc() {
        #[cfg(target_arch = "x86_64")]
        let arch = Arch::X86_64;
        #[cfg(target_arch = "aarch64")]
        let arch = Arch::Aarch64;
        let expected: Vec<u32> = vec![
            libc::SYS_socket,
            libc::SYS_connect,
            libc::SYS_bind,
            libc::SYS_listen,
            libc::SYS_accept,
            libc::SYS_accept4,
            libc::SYS_socketpair,
            libc::SYS_execve,
            libc::SYS_execveat,
            libc::SYS_ptrace,
            libc::SYS_process_vm_readv,
            libc::SYS_process_vm_writev,
        ]
        .into_iter()
        .map(|n| n as u32)
        .collect();
        for nr in expected {
            assert!(arch.denied().contains(&nr), "syscall {nr} missing");
        }
    }
}
