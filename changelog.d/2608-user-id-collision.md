Fixed:

- fix(user): qrdbd builds one user id generator per process and gives it to every user store; two generators with one node seed gave two users created in the same millisecond one id. A user create now refuses an id that already holds a record instead of overwriting it.
