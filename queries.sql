-- name: CreatePoolItem :one
INSERT INTO pool_items(name, val) VALUES(?,?) RETURNING id;
-- name: CreatePoolItem5 :exec
INSERT INTO pool_items5(name, val) VALUES(?,?);
