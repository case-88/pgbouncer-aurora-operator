// Package cache 는 관측 사실을 어디에 두고 누가 쓰고 누가 읽는가를 정한다(§5.9).
// slot 마다 쓰는 worker 는 하나이고, 값은 완성된 새 값으로 통째로 바꿔 끼우며, tick 은 Load 로 깊이 복사해 간다.
package cache
