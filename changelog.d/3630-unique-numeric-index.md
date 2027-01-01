Fixed:

- **A unique numeric index refuses a number another key holds (#3630).** The
  index looked the number up in a form it does not store, found nothing and
  accepted the second key. It now looks up the stored form, in single writes
  and in batches. A unique numeric index created over records that already
  hold a number twice indexes the first of them and logs the other, as a
  unique text index does. The entries on disk keep their form. A transaction
  or batch proposed before the cluster feature `ordered-unique-check` is
  enabled keeps the outcome it had.
