-- name: CreatePoolItem :one
INSERT INTO pool_items(name, val) VALUES(?,?) RETURNING id;
-- name: CreatePoolItem5 :exec
INSERT INTO pool_items5(name, val) VALUES(?,?);
-- name: GetItem :one
SELECT name, val FROM items WHERE id=?;
-- name: CreateItem :one
INSERT INTO items(name, val) VALUES(?,?) RETURNING id;
