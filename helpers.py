from __future__ import annotations

import asyncio
import os
import pwd
from dataclasses import dataclass, field
from ipaddress import AddressValueError, IPv4Address
from itertools import count
from json import JSONDecodeError
from random import shuffle
from socket import AF_INET, SOCK_DGRAM, socket
from typing import (
    Any,
    Generator,
    Literal,
    AsyncGenerator,
    Callable,
    AsyncContextManager,
)
from pathlib import Path
import aiofiles
from yarl import URL
import ctypes

from aiohttp import (
    BasicAuth as _BasicAuth,
)
from aiohttp import (
    ClientConnectorError,
    ClientOSError,
    ClientSession,
    ClientTimeout,
    ConnectionTimeoutError,
    ContentTypeError,
    TCPConnector,
    ClientResponse,
    ServerDisconnectedError,
    ClientResponseError,
)

import logging
log = logging.getLogger(__name__)


class BasicAuth(_BasicAuth):
    def __rich_repr__(self) -> Generator[tuple[str, str], None, None]:
        yield "login", self.login
        yield "password", "*****"
        yield "encoding", self.encoding


def malloc_trim() -> None:
    """This is particularly useful when a Queue is at a highwater mark, and
    Python has released the memory - this tells glibc to release memory back to
    the OS"""
    ctypes.CDLL("libc.so.6").malloc_trim(0)


@dataclass
class EnrolledToken:
    slot_id: str
    token_type: Literal["pkcs11", "password", "tpm2"]

    @classmethod
    def from_string(cls, line: str) -> EnrolledToken:
        items = [x.strip() for x in line.split()]

        if len(items) != 2:
            raise ValueError(f"Invalid token line format: {line}")

        slot_id, token_type = items

        if token_type not in ("pkcs11", "password", "tpm2"):
            raise ValueError(f"Invalid token type: {token_type}")

        return cls(slot_id=slot_id, token_type=token_type)  # type: ignore[arg-type]


@dataclass
class EnrolledTokens:
    tokens: dict[str, EnrolledToken] = field(default_factory=dict)

    @classmethod
    async def from_systemd(cls) -> EnrolledTokens | None:
        cmd = ["systemd-cryptenroll", "/dev/mapper/vg_flux-lvm_system"]
        try:
            raw = await exec_binary(cmd)
        except ExecBinaryError:
            log.exception("Unable to get enrolled tokens")
            return None

        lines = raw.splitlines()

        if len(lines) <= 1:
            return cls()

        tokens = {}

        # the first line is a header
        for line in lines[1:]:
            token = EnrolledToken.from_string(line)
            tokens[token.slot_id] = token

        return cls(tokens)

    @property
    def is_enrolled(self) -> bool:
        return any(
            x for x in self.tokens.values() if x.token_type != "password"
        )


class ExecBinaryError(ChildProcessError):
    def __init__(self, cmd: list[str], stdout: bytes, stderr: bytes):
        self.__cmd = cmd
        self.__stderr = stderr
        super().__init__([cmd, (stdout, stderr)])

    def stderr(self):
        return self.__stderr.decode(errors="ignore")

    def __str__(self):
        return "Failed to execute '{}', error: {}".format(
            " ".join(self.__cmd), self.stderr()
        )


def demote(user_uid, user_gid):
    def result():
        os.setgid(user_gid)
        os.setuid(user_uid)

    return result


async def exec_binary(
    cmd: list[str],
    expect_returncode: int = 0,
    cwd: str | None = None,
    user: str | None = None,
    env: dict | None = None,
) -> str:
    if len(cmd) == 0:
        raise ChildProcessError("Cannot execute empty cmd")

    extra_params: dict[str, Any] = {}

    if cwd is not None:
        extra_params["cwd"] = cwd

    if user is not None:
        try:
            pw_record = pwd.getpwnam(user)
        except KeyError:
            raise ChildProcessError("User not found")

        extra_params["preexec_fn"] = demote(pw_record.pw_uid, pw_record.pw_gid)

    if env:
        extra_params["env"] = env

    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            **extra_params,
        )
    except FileNotFoundError:
        raise ChildProcessError(f"Binary not found: {cmd[0]}, is it installed?")

    try:
        stdout, stderr = await proc.communicate()
        if proc.returncode != expect_returncode:
            raise ExecBinaryError(cmd, stdout, stderr)
    except asyncio.CancelledError:
        if proc.returncode is None:
            proc.terminate()
            return_code = await proc.wait()
            log.info(
                "Cmd: %s cancelled and terminated. Exit code: %s",
                cmd[0],
                return_code,
            )
        raise asyncio.CancelledError()

    return stdout.decode()


async def do_http(
    url: URL | str,
    verb: Literal["get", "post", "head"] = "get",
    *,
    data: Any = None,
    connect_timeout: int = 3,
    max_tries: int = 3,
    retry_interval: int = 1,
    credentials: list[str] | None = None,
    headers: dict | None = None,
    verify_ssl: bool | None = None,
    total_timeout: int | None = None,
    status_only: bool = False,
) -> Any:
    timeout = ClientTimeout(connect=connect_timeout, total=total_timeout)
    conn = TCPConnector(family=AF_INET)

    auth = None
    res = None

    if credentials:
        # user password
        auth = BasicAuth(*credentials)

    async with ClientSession(
        connector=conn,
    ) as session:
        for attempt in count(start=1):
            if max_tries and attempt > max_tries:
                break

            remaining = max(0, max_tries - attempt)

            try:
                method: Callable[..., AsyncContextManager[ClientResponse]] = (
                    getattr(session, verb)
                )

                async with method(
                    url,
                    timeout=timeout,
                    auth=auth,
                    headers=headers,
                    json=data,
                    ssl=verify_ssl,
                ) as resp:
                    if status_only:
                        try:
                            resp.raise_for_status()
                        except ClientResponseError:
                            continue
                        else:
                            res = True
                            break

                    if resp.status in [429, 500, 502, 503, 504]:
                        log.debug("bad response: %s", resp.status)
                        if remaining or not max_tries:
                            await asyncio.sleep(retry_interval)

                        continue

                    if resp.status in [401, 403, 404]:
                        log.info("URL: %s, status: %s", url, resp.status)
                        return None

                    if verb == "head":
                        return resp.headers

                    try:
                        res = await resp.json()
                    except (JSONDecodeError, ContentTypeError):
                        log.error("Unable to decode response for: %s", url)
                        res = None
                    break

            except (
                ClientConnectorError,
                ConnectionTimeoutError,
                ClientOSError,
                ServerDisconnectedError,
                asyncio.TimeoutError,
            ):
                # ClientOSError: have seen Connection reset by peer
                log.info(
                    "Unable to connect to: %s. Retries: %s remaining. Interval: %ss",
                    url,
                    remaining,
                    retry_interval,
                )

                if remaining or not max_tries:
                    await asyncio.sleep(retry_interval)

    return res


async def do_http_iter(
    url: str,
    verb: str = "get",
    *,
    data: Any = None,
    connect_timeout: int = 3,
    read_timeout: int = 10,
    max_tries: int = 3,
    retry_interval: int = 1,
    credentials: list | None = None,
    headers: dict | None = None,
    verify_ssl: bool | None = None,
) -> Any | AsyncGenerator:
    timeout = ClientTimeout(connect=connect_timeout, sock_read=read_timeout)
    conn = TCPConnector(family=AF_INET)

    auth = None
    ssl = None

    if credentials:
        # user password
        auth = BasicAuth(*credentials)

    if verify_ssl is not None:
        ssl = verify_ssl

    async with ClientSession(
        connector=conn,
    ) as session:
        for attempt in count(start=1):
            if max_tries and attempt > max_tries:
                break

            remaining = max(0, max_tries - attempt)

            try:
                method: Callable[..., AsyncContextManager[ClientResponse]] = (
                    getattr(session, verb)
                )

                async with method(
                    url,
                    timeout=timeout,
                    auth=auth,
                    headers=headers,
                    json=data,
                    ssl=ssl,
                ) as resp:
                    if resp.status in [429, 500, 502, 503, 504]:
                        log.warning(
                            "URL: %s, Status: %s... retrying", url, resp.status
                        )
                        if remaining or not max_tries:
                            await asyncio.sleep(retry_interval)

                        continue

                    if resp.status in [401, 403]:
                        break

                    # This header must always be present
                    content_length = int(resp.headers.get("Content-Length"))
                    bytes_downloaded = 0
                    percent_logged = 0

                    async for chunk, _ in resp.content.iter_chunks():
                        bytes_downloaded += len(chunk)
                        percent = int((bytes_downloaded / content_length) * 100)
                        if percent > percent_logged and percent % 5 == 0:
                            percent_logged = percent
                            log.info("URL: %s, %s%% downloaded", url, percent)

                        yield chunk

                    break

            except (
                ClientConnectorError,
                ConnectionTimeoutError,
                ClientOSError,
                ServerDisconnectedError,
                asyncio.TimeoutError,
            ):
                log.warning(
                    "Unable to connect to: %s. Retries: %s remaining. Interval: %ss",
                    url,
                    remaining,
                    retry_interval,
                )

                if remaining or not max_tries:
                    await asyncio.sleep(retry_interval)


async def do_http_to_file(
    url: URL | str,
    dest_path: Path,
    connect_timeout: int = 3,
    read_timeout: int = 15,
) -> bool:
    timeout = ClientTimeout(connect=connect_timeout, sock_read=read_timeout)
    conn = TCPConnector(family=AF_INET)

    async with ClientSession(
        connector=conn,
    ) as session:
        try:
            file_handler = await aiofiles.open(dest_path, "wb")
        except PermissionError:
            return False

        try:
            async with session.get(url, timeout=timeout) as resp:
                if resp.status != 200:
                    log.warning("Bad response received: %s", resp)

                    return False

                async for chunk in resp.content.iter_chunked(16777216):  # 16Mib
                    await file_handler.write(chunk)
        except (
            ClientConnectorError,
            ConnectionTimeoutError,
            ClientOSError,
            ServerDisconnectedError,
            asyncio.TimeoutError,
        ):
            # ClientOSError: have seen Connection reset by peer
            log.info(
                "Unable to connect to: %s",
                url,
            )
            return False

        finally:
            await file_handler.close()

        return True


async def get_public_ip(retry_forever=False, max_attempts=3) -> str:
    # move this to use fluxbenchd first

    providers = [
        "ifconfig.me",
        "api.ipify.org",
        "ipshow.me",
        "icanhazip.com",
    ]
    shuffle(providers)

    attempts_remaining = max_attempts
    # ifconfig.me is weird - they use the UA header for text
    headers = {"Accept": "*/*", "User-Agent": "curl/8.7.1"}

    ip = ""

    async def get_first_response():
        data = ""

        timeout = ClientTimeout(connect=1, total=3)
        # this must be within the closure... otherwise you get session closed
        # errors on retries, i.e. a connector is not reuseable
        conn = TCPConnector(family=AF_INET)

        async with ClientSession(connector=conn, headers=headers) as session:
            for provider in providers:
                url = f"https://{provider}"

                try:
                    async with session.get(url, timeout=timeout) as resp:
                        # should probably just raise for status?
                        if resp.status in [429, 500, 502, 503, 504]:
                            log.info(
                                "Url: %s, Bad response: %s",
                                url,
                                resp.status,
                            )
                            continue

                        try:
                            data = await resp.text()
                        except UnicodeDecodeError:
                            log.warning(
                                "Unable to decode IP address response. Status: %s",
                                resp.status,
                            )
                            continue

                        # icanhazip adds a newline for some stupid reason
                        data = data.strip()

                except (
                    ClientConnectorError,
                    ConnectionTimeoutError,
                    ServerDisconnectedError,
                    ClientOSError,
                ) as e:
                    log.info("Unable to connect to %s, error: %s", url, e)
                    continue

                try:
                    IPv4Address(data)
                except AddressValueError:
                    log.warning("Received unparseable IP address: %s", data)
                    data = ""
                else:
                    break

        return data

    while not ip:
        ip = await get_first_response()

        if not retry_forever:
            attempts_remaining -= 1

            if not attempts_remaining:
                break

        if not ip:
            await asyncio.sleep(10)

    return ip


def get_network_ipv4_address() -> str:
    try:
        with socket(AF_INET, SOCK_DGRAM) as s:
            s.connect(("8.8.8.8", 80))
            ip = s.getsockname()[0]
    except OSError:
        return ""

    return ip


if __name__ == "__main__":

    async def main():
        print(await get_public_ip())

    asyncio.run(main())
