# LocalStorage certification testing

This project aims to test the LocalStorage component under various conditions.

## Test plan

- Invocation
  - create file and get data success
  - get error when file not exists
  - delete file success
  - list files
  - create and get file with `fromTemp` enabled (rootPath resolved inside the OS temporary directory)
