@e2e @e2e_image
Feature: 复用项目参考图
  Scenario: 只读检查十款历史三图
    Given 已核对的历史清单、回执和独立索引
    When 逐款挂载并拦截真实请求
    Then 十次请求的三图与提示词均匹配且零放行

  Scenario: 已核验三图只生成一张
    Given 新任务和同一项目的可用索引
    When 授权一张并用零授权重放
    Then 成图使用原编号且无需上传
