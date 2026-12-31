# -*- coding=utf-8 -*-
import io
import json
import logging
import re

from zettarepl.replication.error import ReplicationError
from zettarepl.replication.task.encryption import KeyFormat
from zettarepl.transport.interface import ExecException

logger = logging.getLogger(__name__)

__all__ = ["EncryptionContext"]


class EncryptionContext:
    def __init__(self, replication_process, shell):
        self.replication_process = replication_process
        self.shell = shell

        self.tmp_key_dir = None

    def enter(self):
        if self.replication_process.encryption.inherit:
            return ["encryption"], {}
        else:
            if self.replication_process.encryption.key_location == "$TrueNAS":
                self.tmp_key_dir = self.shell.exec(["mktemp", "-d", "/tmp/zettarepl-key-XXXXXXXXXX"]).strip()
                key_location = f"{self.tmp_key_dir}/key"
            else:
                key_location = self.replication_process.encryption.key_location

            self.shell.put_file(
                io.BytesIO(self.replication_process.encryption.key.encode("utf-8")), key_location, 0o600,
            )

            return [], {
                "encryption": "on",
                "keyformat": self.replication_process.encryption.key_format.value,
                "keylocation": f"file://{key_location}"
            }

    def exit(self, success):
        if self.tmp_key_dir is not None:
            self.shell.exec(["rm", "-r", self.tmp_key_dir])

        if (
            success and
            self.replication_process.encryption.key_location == "$TrueNAS" and
            self.replication_process.encryption.key_format != KeyFormat.PASSPHRASE
        ):
            args = ["midclt", "call", "pool.dataset.insert_or_update_encrypted_record"]
            record = json.dumps({
                "name": self.replication_process.target_dataset,
                "encryption_key": self.replication_process.encryption.key,
                "key_format": self.replication_process.encryption.key_format.value.upper(),
            })
            try:
                version = re.search(r"([0-9]+)\.", self.shell.exec(["midclt", "call", "system.version"]))
                if version and int(version.group(1)) >= 27:
                    self.shell.exec(args + ["-"], stdin=record.encode("utf-8"))
                else:
                    # `midclt` before TrueNAS 27 cannot read an argument from stdin, so the key goes on its command line
                    self.shell.exec(args + [record])
            except ExecException as e:
                if e.returncode == 127:  # sh: midclt: not found
                    raise ReplicationError(
                        'Replication is configured to store target system dataset encryption key in the TrueNAS '
                        'database, but target system is not a TrueNAS system. Please, use different target dataset '
                        'encryption settings.'
                    ) from None

                raise
