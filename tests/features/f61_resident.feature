@e2e @e2e_batch
Feature: 单账号常驻三图生成
  Scenario: 十款衣服独占同一浏览器会话
    Given 仓库外已授权的十款三图清单
    When 在同一项目逐款生成一张
    Then 十份回执和成图通过离线复查且不会重发
