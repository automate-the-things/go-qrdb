Fixed:

- **A leadership transfer to a replica that has just restarted completes instead of timing out (#2976).** For one election timeout after a restart a replica ignores the leader's request to take over, and the request was sent only once, so `qrdb admin member transfer-leadership` answered a timeout with leadership where it was. The node now sends the request once more, 2.5 seconds after the first, within the same 5 second bound.
