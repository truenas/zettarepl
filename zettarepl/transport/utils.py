# -*- coding=utf-8 -*-
import logging

from .encryption_context import EncryptionContext
from .interface import ReplicationProcess

logger = logging.getLogger(__name__)

__all__ = ["get_properties_exclude_override"]


def get_properties_exclude_override(process: ReplicationProcess, encryption_context: EncryptionContext):
    properties_exclude = []
    properties_override = {}

    if encryption_context:
        context_properties_exclude, context_properties_override = encryption_context.enter()
        properties_exclude += context_properties_exclude
        properties_override.update(**context_properties_override)

    for property in process.properties_exclude:
        if property not in properties_exclude:
            properties_exclude.append(property)
    properties_override.update(process.properties_override)

    return properties_exclude, properties_override
