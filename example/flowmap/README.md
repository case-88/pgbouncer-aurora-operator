# Flowmap generator

`docs/flowmap.html`을 현재 Go 소스의 호출 그래프에서 다시 생성한다.

```bash
./example/flowmap/generate.sh
```

`extract.go`는 production Go 함수와 호출 관계를 추출하고,
`generate.py`는 `descriptions.json`의 설명을 결합해 HTML을 만든다.
