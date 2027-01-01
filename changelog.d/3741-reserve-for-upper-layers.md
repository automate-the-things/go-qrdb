Added:

- **A layer above go-qrdb reserves what it creates (#3741).** A layer that
  creates a resource for a tenant reserves its amounts first, all of them or
  none, in one guarded write of the tenant's record: of two members that
  reserve the last unit at once, one has it. `Commit` turns the reservation
  into use and `Release` gives it back, on any member. What a stopped create
  reserved is settled by the layer's own answer to whether the resource
  exists, and nothing is given back without an answer. Where a limit is `-1`,
  nothing is reserved and nothing is written.
