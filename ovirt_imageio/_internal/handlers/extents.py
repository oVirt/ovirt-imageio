# SPDX-FileCopyrightText: Red Hat, Inc.
# SPDX-License-Identifier: GPL-2.0-or-later

import logging

from .. import backends
from .. import errors
from .. import http
from .. import validate

log = logging.getLogger("extents")


class Handler:
    """
    Handle requests for the /images/ticket-id/extents resource.
    """

    def __init__(self, config, auth):
        self.config = config
        self.auth = auth

    def get(self, req, resp, ticket_id):
        if not ticket_id:
            raise http.Error(http.BAD_REQUEST, "Ticket id is required")

        try:
            ticket = self.auth.authorize(ticket_id, "read")
            ctx = backends.get(req, ticket, self.config)
        except errors.AuthorizationError as e:
            resp.close_connection()
            raise http.Error(http.FORBIDDEN, str(e))

        context = validate.enum(
            req.query, "context", ("zero", "dirty"), default="zero")

        if context == "dirty" and not ticket.dirty:
            raise http.Error(
                http.NOT_FOUND, "Ticket does not support dirty extents")

        start = _query_integer(req.query, "start", default=0)
        length = _query_integer(req.query, "length", default=None)

        image_size = min(ticket.size, ctx.backend.size())
        if start > image_size:
            raise http.Error(
                http.REQUESTED_RANGE_NOT_SATISFIABLE,
                "Requested start is beyond end of image",
                content_range="bytes */{}".format(image_size))

        if length is None:
            length = image_size - start
        elif start + length > image_size:
            raise http.Error(
                http.REQUESTED_RANGE_NOT_SATISFIABLE,
                "Requested extents range is beyond end of image",
                content_range="bytes */{}".format(image_size))

        log.info(
            "[%s] EXTENTS transfer=%s context=%s start=%s length=%s",
            req.client_addr, ticket.transfer_id, context, start, length)

        with req.clock.run("extents"):
            try:
                if length == 0:
                    extents = []
                else:
                    extents = [
                        ext.to_dict()
                        for ext in ctx.backend.extents(
                            context=context,
                            offset=start,
                            length=length)
                    ]
            except errors.UnsupportedOperation as e:
                raise http.Error(http.NOT_FOUND, str(e))

        resp.send_json(extents)


def _query_integer(query, name, default=None):
    value = query.get(name)
    if value is None:
        return default

    try:
        value = int(value)
    except ValueError:
        raise http.Error(
            http.BAD_REQUEST,
            "Invalid integer value for {}: {!r}".format(name, value))

    if value < 0:
        raise http.Error(
            http.BAD_REQUEST,
            "Invalid negative value for {}: {}".format(name, value))

    return value
