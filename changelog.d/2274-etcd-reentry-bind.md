Fixed:

- An etcd listener stopped right after it started now frees its address before the stop returns (#2274). Before, a restart on the same address (an adopted setting, or a replaced database) could fail with "address already in use".
