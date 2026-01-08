#!/usr/bin/env python3

import subprocess
import argparse
import datetime
import json
import sys
import re
import os
import math
import mmap
import shutil
import tempfile
import fcntl
import struct
from collections import Counter
from typing import Optional

ssh_opts = ['-oStrictHostKeyChecking=no']
events_re = re.compile(r'change peer-device name:(\S+) peer-node-id:(\d+) conn-name:(\S+) volume:0 replication:(\w+)->(\w+)')
progress_re = re.compile(r'change peer-device name:(\S+) peer-node-id:(\d+) conn-name:(\S+) volume:0 done:(\d+\.\d+)')

host_name = os.uname()[1]
output_json = False
this_prog_path = os.path.realpath(__file__)
this_prog_name = os.path.basename(this_prog_path)

REQUIRED_TOOLS = ['kpartx', 'blkid', 'drbdsetup', 'drbdmeta', 'lvcreate', 'lvremove',
                  'mount', 'umount', 'ssh', 'scp', 'mktemp']


def check_required_tools() -> None:
    """Check that all required external tools are available.

    Exits with error message if any tool is missing.
    """
    missing = []
    for tool in REQUIRED_TOOLS:
        if shutil.which(tool) is None:
            missing.append(tool)

    if missing:
        print(f'Error: Required tools not found: {", ".join(missing)}', file=sys.stderr)
        print('Please install the missing tools and try again.', file=sys.stderr)
        sys.exit(1)


class LVMSnapShot:
    """Context manager for creating and managing LVM snapshots."""

    def __init__(self, backing_dev: str, snapshot_size: str = '1G'):
        self.backing_dev = backing_dev
        self.snapshot_size = snapshot_size

        lv_name = os.path.basename(backing_dev)
        vg_path = os.path.dirname(backing_dev)

        timestamp = datetime.datetime.now().strftime('%Y%m%d_%H%M%S')
        self.snapshot_name = f'{lv_name}_snap_{timestamp}'
        self.snapshot_path = os.path.join(vg_path, self.snapshot_name)

    def __enter__(self) -> 'LVMSnapShot':
        subprocess.run(['lvcreate', '-s', '-L', self.snapshot_size,
                       '-n', self.snapshot_name, self.backing_dev],
                      check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> bool:
        subprocess.run(['lvremove', '-f', self.snapshot_path],
                      check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        return False

def log(*args, **kwargs):
    if not output_json:
        print(*args, **kwargs)

def log_peer_result(peer_result: dict):
    for key in peer_result:
        key_str = '-'.join(sorted(key))
        log(f'\r {key_str} out-of-sync: {peer_result[key]["value_KiB"]} KiB')

def run_remote_script(peer_name: str, script_args: list, copy_script: bool = False,
                     json_object_hook=None) -> dict:
    """Run this script on a remote peer via SSH and return JSON result.

    Args:
        peer_name: The peer hostname to SSH into
        script_args: Arguments to pass to the remote script (--json is added automatically)
        copy_script: Whether to copy the script to the remote host first via SCP
        json_object_hook: Optional object_hook for json.load()

    Returns:
        Parsed JSON output from the remote script
    """
    try:
        if copy_script:
            subprocess.run(['scp'] + ssh_opts + ['-q', this_prog_path, f'{peer_name}:/tmp/'],
                          check=True)

        args = ['ssh'] + ssh_opts + [peer_name, f'/tmp/{this_prog_name}', '--json'] + script_args

        with subprocess.Popen(args, stdout=subprocess.PIPE) as p:
            if json_object_hook:
                return json.load(p.stdout, object_hook=json_object_hook)
            else:
                return json.load(p.stdout)
    except subprocess.CalledProcessError as e:
        print(f'\nError: Failed to connect to peer "{peer_name}"', file=sys.stderr)
        print('This tool requires passwordless SSH access to all peer nodes.', file=sys.stderr)
        print('Please set up SSH keys and use ssh-agent to enable passwordless login:', file=sys.stderr)
        print('  1. Generate SSH key: ssh-keygen', file=sys.stderr)
        print('  2. Copy public key to all peers', file=sys.stderr)
        sys.exit(10)

def get_oos(res_name: str, peer_node_id: int) -> int:
    with subprocess.Popen(['drbdsetup', 'status', res_name, '--json'], stdout=subprocess.PIPE) as p:
        res_status_json = json.load(p.stdout)
    [con] = [con for con in res_status_json[0]['connections'] if con['peer-node-id'] == peer_node_id]
    return con['peer_devices'][0]['out-of-sync']


def wait_verify(res_name: str, peer_node_id: int) -> None:
    # drbdsetup events2 <res_name> seems to have a bug. It often stops
    # reporting any events. Therefore, I am filtering for the right resource
    # in the Python code.
    with subprocess.Popen(['drbdsetup', 'events2', '--diff'], stdout=subprocess.PIPE) as p:
        for line in p.stdout:
            m = events_re.match(line.decode('utf-8'))
            if not m:
                m = progress_re.match(line.decode('utf-8'))
                if not m:
                    continue
                m_res_name, peer_id, conn_name, percent = m.groups()
                if m_res_name != res_name or int(peer_id) != peer_node_id:
                    continue
                log(f'\r {host_name}-{conn_name} {percent}%', end='', flush=True)
                continue
            m_res_name, peer_id, conn_name, from_state, to_state = m.groups()
            if m_res_name != res_name or int(peer_id) != peer_node_id:
                continue
            if from_state in ['VerifyS', 'VerifyT'] and to_state == 'Established':
                break


def verify_peer(res_name: str, peer_json: dict) -> int:
    peer_node_id = peer_json['peer-node-id']

    log(f' {host_name}-{peer_json["name"]} start', end='', flush=True)
    subprocess.run(['drbdsetup', 'verify', res_name, str(peer_node_id), '0'])
    wait_verify(res_name, peer_node_id)
    oos = get_oos(res_name, peer_node_id)
    log(f'\r {host_name}-{peer_json["name"]} out-of-sync: {oos} KiB')
    return oos


def backing_dev_res(res_name: str) -> str:
    with subprocess.Popen(['drbdsetup', 'show', res_name, '--json'], stdout=subprocess.PIPE) as p:
        show_json = json.load(p.stdout)
    return show_json[0]['_this_host']['volumes'][0]['backing-disk']


def parse_bitmap_for_peer(metadata_stream, peer_node_id: int) -> tuple:
    """Parse DRBD metadata dump to extract bitmap for a specific peer."""
    # First, find the peer section and get the bitmap-index
    bitmap_index = None
    bm_byte_per_bit = None
    in_peer_section = False
    peer_pattern = re.compile(rf'peer\[{peer_node_id}\]\s*{{')
    bitmap_index_pattern = re.compile(r'bitmap-index\s+(-?\d+);')
    bm_byte_per_bit_pattern = re.compile(r'bm-byte-per-bit\s+(\d+);')

    for raw_line in metadata_stream:
        line = raw_line.decode('utf-8').rstrip('\n')
        if peer_pattern.search(line):
            in_peer_section = True
        elif in_peer_section:
            match = bitmap_index_pattern.search(line)
            if match:
                bitmap_index = int(match.group(1))
                if bitmap_index == -1:
                    return (bm_byte_per_bit, bytes())  # No bitmap for this peer
                break
            elif line.strip() == '}':
                in_peer_section = False

    if bitmap_index is None:
        raise RuntimeError(f'Peer with node-id {peer_node_id} not found in metadata')

    for raw_line in metadata_stream:
        line = raw_line.decode('utf-8').rstrip('\n')
        if bm_byte_per_bit is None:
            match = bm_byte_per_bit_pattern.search(line)
            if match:
                bm_byte_per_bit = int(match.group(1))
                break

    if bm_byte_per_bit is None:
        raise RuntimeError('bm-byte-per-bit field not found in metadata')

    # Now find and parse the bitmap[bitmap_index] section
    bitmap_pattern = re.compile(rf'bitmap\[{bitmap_index}\]\s*{{')
    in_bitmap_section = False
    result = bytearray()

    for raw_line in metadata_stream:
        line = raw_line.decode('utf-8').rstrip('\n')
        if bitmap_pattern.search(line):
            in_bitmap_section = True
            continue
        elif in_bitmap_section:
            if line.strip() == '}':
                break
            if line.strip().startswith('#'):
                continue

            # Handle "X times 0xVALUE;" format and individual "0xVALUE;" values
            times_matches = list(re.finditer(r'(\d+)\s+times\s+(0x[0-9A-Fa-f]+);', line))
            if times_matches:
                for times_match in times_matches:
                    count = int(times_match.group(1))
                    value = int(times_match.group(2), 16)
                    value_bytes = value.to_bytes(8, byteorder='little')
                    for _ in range(count):
                        result.extend(value_bytes)
                continue

            # Handle standalone "0xVALUE;" values
            hex_matches = list(re.finditer(r'(0x[0-9A-Fa-f]+);', line))
            if hex_matches:
                for hex_match in hex_matches:
                    value = int(hex_match.group(1), 16)
                    result.extend(value.to_bytes(8, byteorder='little'))
                continue

            raise RuntimeError(f'Unexpected characters {line} found in metadata')

    return (bm_byte_per_bit, bytes(result))


def get_oos_bitmap(res_json: dict, peer: str) -> tuple:
    """Get the out-of-sync bitmap for a specific peer.

    Creates an LVM snapshot of the backing device, dumps DRBD metadata,
    and extracts the bitmap for the specified peer.
    """
    res_name = res_json['name']
    backing_dev = backing_dev_res(res_name)

    [peer_node_id] = [conn['peer-node-id'] for conn in res_json['connections'] if conn['name'] == peer]

    with LVMSnapShot(backing_dev) as snapshot:
        with subprocess.Popen(['drbdmeta', '0', 'v09', snapshot.snapshot_path, 'internal', 'dump-md', '--force'],
                             stdout=subprocess.PIPE,
                             stderr=subprocess.PIPE) as proc:
            bm_byte_per_bit, bitmap_data = parse_bitmap_for_peer(proc.stdout, peer_node_id)

            proc.wait()
            if proc.returncode != 0:
                raise subprocess.CalledProcessError(proc.returncode, proc.args)

    return (bm_byte_per_bit, bitmap_data)


def verify_res(res_json: dict, peers, level2: bool) -> dict:
    res_name = res_json['name']
    diskful_peers = []
    result_json = { 'oos': {} }

    if res_json['devices'][0]['disk-state'] != 'Diskless':
        # local backing disk exists. Run verify.
        log(f'Running verify operations for {res_name}, from this host first, then between the remotes')
        for peer_json in res_json['connections']:
            peer_name = peer_json['name']
            if peers and peer_name not in peers:
                continue
            peer_disk_state = peer_json['peer_devices'][0]['peer-disk-state']
            if peer_disk_state not in ['Diskless', 'DUnknown']:
                oos = verify_peer(res_name, peer_json)
                result_json['oos'][frozenset([host_name, peer_name])] = {'value_KiB': oos}
                diskful_peers.append(peer_json)
    else:
        print(f'Ignoring {res_name}, because it is Diskless', file=sys.stderr)
        return result_json

    if len(diskful_peers) >= 1:
        for i, peer_json in enumerate(diskful_peers):
            peer_name = peer_json['name']
            peers = [p['name'] for j, p in enumerate(diskful_peers) if j > i]
            if not peers:
                continue

            script_args = ['--resource', res_name, '--level2', '--peers'] + peers
            log(f' {peer_name} [remote]', end='', flush=True)

            peer_result = run_remote_script(peer_name, script_args, copy_script=True)
            oos_update = json_key_to_frozenset(peer_result[res_name]['oos'])
            result_json['oos'].update(oos_update)
            log_peer_result(oos_update)

    return result_json

def iterate_oos_offsets(bm_byte_per_bit: int, bitmap_data: bytes):
    """Yield disk offsets (in bytes) for each set bit in the bitmap."""
    for byte_offset in range(0, len(bitmap_data), 8):
        # Read 8 bytes as a 64-bit little-endian integer
        value = int.from_bytes(bitmap_data[byte_offset:byte_offset+8], byteorder='little')

        if value == 0:
            continue

        for bit_pos in range(64):
            if value & (1 << bit_pos):
                bit_number = (byte_offset // 8) * 64 + bit_pos
                yield bit_number

def shannon_entropy(data: bytes) -> float:
    """Calculate Shannon entropy of binary data.

    Returns entropy in bits per byte (0.0 to 8.0).
    Higher values indicate more randomness/information.
    """
    if not data:
        return 0.0

    # Count frequency of each byte value (0-255)
    byte_counts = Counter(data)
    data_len = len(data)

    # Calculate Shannon entropy
    entropy = 0.0
    for count in byte_counts.values():
        if count > 0:
            probability = count / data_len
            entropy -= probability * math.log2(probability)

    return entropy

def get_oos_blocks_entropy(backing_dev: str, bm_byte_per_bit: int, bitmap_data: bytes) -> dict:
    """Calculate Shannon entropy for each out-of-sync block.

    Reads blocks from the backing device without placing them in the
    OS's buffer cache or page cache.

    Returns a dict mapping bit_number to entropy.
    """
    entropy_dict = {}

    fd = os.open(backing_dev, os.O_RDONLY | os.O_DIRECT)
    try:
        # Create page-aligned buffer using anonymous mmap
        buffer = mmap.mmap(-1, bm_byte_per_bit)
        try:
            for bit_number in iterate_oos_offsets(bm_byte_per_bit, bitmap_data):
                disk_offset = bit_number * bm_byte_per_bit
                bytes_read = os.preadv(fd, [buffer], disk_offset)
                entropy = shannon_entropy(buffer[:bytes_read])
                entropy_dict[bit_number] = entropy
        finally:
            buffer.close()
    finally:
        os.close(fd)

    return entropy_dict

def fetch_peer_entropy(peer_name: str, res_name: str, target_peer: str) -> dict:
    """Fetch OOS block entropy from a remote peer via SSH.

    Args:
        peer_name: The peer to SSH into
        res_name: The resource name
        target_peer: The peer to calculate entropy for

    Returns:
        Dictionary mapping bit_number to entropy value
    """
    script_args = ['--resource', res_name, '--entropy-only', '--peers', target_peer]
    return run_remote_script(peer_name, script_args, copy_script=False,
                           json_object_hook=lambda d: {int(k): v for k, v in d.items()})

def process_res(res_json: dict, peers, level2: bool) -> dict:
    res_name = res_json['name']
    entropy_map = {}

    result_json = verify_res(res_json, peers, level2)

    for connection_hosts, oos_dict in result_json['oos'].items():
        if oos_dict['value_KiB'] > 0:
            if host_name in connection_hosts:
                [peer_name] = connection_hosts - {host_name}
                log(f' Calculating entropy for all out-of-sync blocks {host_name}-{peer_name}',end='', flush=True)
                oos_bitmap = get_oos_bitmap(res_json, peer_name)
                backing_dev = backing_dev_res(res_name)
                oos_blocks_entropy = get_oos_blocks_entropy(backing_dev, *oos_bitmap)
                entropy_map[connection_hosts] = { host_name: oos_blocks_entropy }

                peer_oos_blocks_entropy = fetch_peer_entropy(peer_name, res_name, host_name)
                entropy_map[connection_hosts][peer_name] = peer_oos_blocks_entropy

                local_higher = 0
                peer_higher = 0

                for bit_number, entropy in oos_blocks_entropy.items():
                    peer_entropy = peer_oos_blocks_entropy.get(bit_number)
                    if peer_entropy is not None:
                        if entropy > peer_entropy:
                            local_higher += 1
                        elif peer_entropy > entropy:
                            peer_higher += 1

                bm_byte_per_bit = oos_bitmap[0]
                bm_kbyte_per_bit = bm_byte_per_bit // 1024
                log(f'\r {host_name} has higher entropy for {local_higher*bm_kbyte_per_bit} KiB\x1b[K')
                log(f' {peer_name} has higher entropy for {peer_higher*bm_kbyte_per_bit} KiB')
                result_json['oos'][connection_hosts][f'{host_name} higher'] = local_higher
                result_json['oos'][connection_hosts][f'{peer_name} higher'] = peer_higher
                result_json['oos'][connection_hosts][f'block_size'] = bm_byte_per_bit
            else:
                [peer_name1, peer_name2] = sorted(connection_hosts)
                log(f' Calculating entropy for remote connection {peer_name1}-{peer_name2}', end='', flush=True)

                peer1_oos_blocks_entropy = fetch_peer_entropy(peer_name1, res_name, peer_name2)
                peer2_oos_blocks_entropy = fetch_peer_entropy(peer_name2, res_name, peer_name1)

                peer1_higher = 0
                peer2_higher = 0

                for bit_number, entropy in peer1_oos_blocks_entropy.items():
                    peer2_entropy = peer2_oos_blocks_entropy.get(bit_number)
                    if peer2_entropy is not None:
                        if entropy > peer2_entropy:
                            peer1_higher += 1
                        elif peer2_entropy > entropy:
                            peer2_higher += 1

                bm_byte_per_bit = result_json['oos'][connection_hosts][f'block_size']
                bm_kbyte_per_bit = bm_byte_per_bit // 1024
                log(f'\r {peer_name1} has higher entropy for {peer1_higher*bm_kbyte_per_bit} KiB\x1b[K')
                log(f' {peer_name2} has higher entropy for {peer2_higher*bm_kbyte_per_bit} KiB')
                result_json['oos'][connection_hosts][f'{peer_name1} higher'] = peer1_higher
                result_json['oos'][connection_hosts][f'{peer_name2} higher'] = peer2_higher

    return result_json

def json_key_to_frozenset(oos_dict: dict) -> dict:
    """Convert OOS dictionary with comma-separated string keys to frozenset keys."""
    result = {}
    for key_str, value in oos_dict.items():
        hosts = key_str.split(',')
        result[frozenset(hosts)] = value
    return result


def frozenset_to_json_key(result_json: dict) -> dict:
    """Convert frozenset keys in OOS dictionary to JSON-serializable format."""
    json_result = {}
    for res_name, res_data in result_json.items():
        json_res_data = res_data.copy()
        json_res_data['oos'] = {
            ','.join(sorted(k)): v for k, v in res_data['oos'].items()
        }
        json_result[res_name] = json_res_data
    return json_result


def main() -> int:
    global output_json
    result_json = {}

    desc = """This program automates running DRBD's verification
operation on all the resources of this host."""
    epilog = """It is intended for
interactive use, as it updates its progress display every 3 seconds.
It starts verifying operations between diskfull peers by copying
itself to those machines (/tmp/ folder) and running itself there. For
that, it requires logging into all peers by ssh without providing a
password. Please use ssh keys and the ssh-agent to enable passwordless
login.  It creates a file in the current working directory with the
name drbd-verify-result_YYYY-MM-DD_HHMM.json that contains the results
in JSON format."""

    arg_parser = argparse.ArgumentParser(description=desc, epilog=epilog)
    arg_parser.add_argument('-j', '--json', dest='json', action='store_true',
                            help='only output json, suspress progress output')
    arg_parser.add_argument('-r', '--resource', dest='res_names', type=str, nargs='*',
                            help='Opereate only on the specified resource')
    arg_parser.add_argument('-2', '--level2', dest='level2', action='store_true',
                            help='For internal use, no recursion')
    arg_parser.add_argument('-e', '--entropy-only', dest='entropy_only', action='store_true',
                            help='For internal use, no recursion')
    arg_parser.add_argument('-p', '--peers', dest='peers', type=str, nargs='*',
                            help='run verify only to these peers')
    args = arg_parser.parse_args()
    output_json = args.json

    check_required_tools()

    with subprocess.Popen(['drbdsetup', 'status', '--json'], stdout=subprocess.PIPE) as p:
        drbd_status_json = json.load(p.stdout)

    if args.res_names:
        work = [res for res in drbd_status_json if res['name'] in args.res_names]
        if not work:
            print('resource(s) does not exist.', file=sys.stderr)
            return 1
    else:
        work = drbd_status_json

    if args.entropy_only:
        if args.res_names is None or len(args.res_names) > 1:
            print('Naming a resource is mandatory in --entropy-only mode', file=sys.stderr)
            sys.exit(10)
        if args.peers is None or len(args.peers) > 1:
            print('Exactly one peer is necessary in --entropy-only mode', file=sys.stderr)
            sys.exit(10)

        res_json = work[0]
        peer_name = args.peers[0]
        oos_bitmap = get_oos_bitmap(res_json, peer_name)
        backing_dev = backing_dev_res(res_json['name'])
        oos_blocks_entropy = get_oos_blocks_entropy(backing_dev, *oos_bitmap)

        print(json.dumps(oos_blocks_entropy))
        return 0

    result_file_name = datetime.datetime.now().strftime('drbd-verify-result_%Y-%m-%d_%H%M.json')
    for res_json in work:
        res_name = res_json['name']
        res_json = process_res(res_json, args.peers, args.level2)
        if res_json['oos'] or args.level2:
            result_json[res_name] = res_json
        if not args.level2:
            with open(result_file_name + '.tmp', 'w') as f:
                f.write(json.dumps(frozenset_to_json_key(result_json), sort_keys=True, indent=4))
            os.rename(result_file_name + '.tmp', result_file_name)

    log(f'all results as JSON (also in file {result_file_name}):')
    print(json.dumps(frozenset_to_json_key(result_json), sort_keys=True, indent=4))
    return 0


if __name__ == '__main__':
    sys.exit(main())
