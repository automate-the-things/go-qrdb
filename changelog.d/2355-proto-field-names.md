Fixed:

- **Module REST responses carry the proto field names (#2355).** A derived module route answers with `display_name`, not `displayName`, for a whole response and for a `response_body` projection. A request body is still read under either name.
