/***************************************************************************************************
Asset:        Zero to Snowflake - Horizon ガバナンス・ハンズオン (Vignette 3)
Version:      v1.2
Copyright(c): 2025 Snowflake Inc. All rights reserved.

シナリオ: 米国チームのアナリストが安全に分析できるガバナンス設計
  依頼「米国のマーケティング担当に、米国の会員とトラック売上を分析させてほしい」
  Tasty Bytes は 15 か国でフードトラックを展開しており、最大の市場は米国（5 都市・トラック 75 台・会員約 4.6 万人）。
  データガバナンス責任者 (tb_data_steward) が、分析ビューの権限を渡したうえで、
  見えてしまう「担当外の国のデータ」と「個人情報 (PII)」を、データの源泉 (raw) で制御します。

  守るのは源泉、見せるのは分析ビュー:
    raw_pos.truck / raw_customer.customer_loyalty   ← 分類・タグ・ポリシーはここにかける
      └ harmonized.*_v                              ← ビューは修正しない
          └ analytics.*_v                           ← 米国アナリストが参照する

構成（スライドのステップと対応）:
  STEP 1. アナリストロールの作成と権限付与   … スライド P100–P106
            1-1 ロール us_analyst を作成
            1-2 DB・スキーマの USAGE を付与
            1-3 分析ビューとウェアハウスのみ付与
            1-4 自分のユーザーにロールを付与
            ▶ 確認ポイント: 15 か国分の PII が丸見え
  STEP 2. 機微データの分類と管理             … スライド P107–P112
            2-1 タグ governance.pii_type を作成
            2-2 分類プロファイルを作成
            2-3 タグマップ (SET_TAG_MAP) を設定
            2-4 自動分類を実行 (SYSTEM$CLASSIFY)
            ▶ 確認ポイント: 列ごとの判定結果
  STEP 3. データ保護ポリシーの適用           … スライド P113–P116
            3-1 マスキングポリシーを作成（列）
            3-2 タグにポリシーを付与
            3-3 行アクセスポリシーを作成（行）
            3-4 源泉の 2 テーブルに付与
            ▶ 確認ポイント: ロールごとの見え方
  STEP 4. 確かめる（どこに何のタグ / ポリシーが効いているか）… スライド P117
  STEP 5. クリーンアップ（後続の章の前に必ず実行）

前提条件:
  - setup.sql 実行済み（tb_data_steward ロールは setup.sql で作成済み）
  - Enterprise Edition 以上
  - 本スクリプトは何度でも再実行可能。末尾のクリーンアップも繰り返し実行できます

ポリシー設計方針（後続の章に影響を与えないために）:
  - 制限するのは「現在のロール (CURRENT_ROLE) が US_ANALYST のとき」だけ。
    tb_admin / tb_data_engineer / tb_dev / tb_analyst / SYSADMIN / ACCOUNTADMIN などには何もしない。
  - IS_ROLE_IN_SESSION ではなく CURRENT_ROLE を使う理由:
    IS_ROLE_IN_SESSION('X') は「X を継承しているロール」や「セカンダリロール」でも TRUE になる。
      - us_analyst は SYSADMIN 配下に接続する（SYSADMIN / ACCOUNTADMIN は us_analyst を継承する）
      - Snowsight の既定は USE SECONDARY ROLES ALL
    そのため「制限する」判定に IS_ROLE_IN_SESSION を使うと、SYSADMIN / ACCOUNTADMIN や、
    セカンダリロールが有効な後続章のロールまで制限されてしまう。
  - 末尾のクリーンアップで、作成したタグ・ポリシー・対応表・ロールをすべて削除する。
****************************************************************************************************/

ALTER SESSION SET query_tag = '{"origin":"sf_sit-is","name":"tb_zts","version":{"major":1, "minor":2},"attributes":{"is_quickstart":1, "source":"sql", "vignette": "governance_with_horizon"}}';

-- 各ロール単体の挙動を確認するため、セカンダリロールを無効化
USE SECONDARY ROLES NONE;

USE DATABASE tb_101;


/*==================================================================================================
 STEP 1. アナリストロールの作成と権限付与                                    （スライド P100–P106）
   アナリストが使うのは整形済みの analytics 層だけ。raw 層への権限は渡さない（最小権限）。
==================================================================================================*/

-- -------------------------------------------------------------------------------------------------
-- [1-1] ロール us_analyst を作成
--       USERADMIN で業務ロールを新規作成し、SYSADMIN の配下に接続する（ロール階層）
-- -------------------------------------------------------------------------------------------------
USE ROLE useradmin;
CREATE ROLE IF NOT EXISTS us_analyst
    COMMENT = 'Tasty Bytes 米国マーケティング担当アナリスト';

USE ROLE securityadmin;
GRANT ROLE us_analyst TO ROLE sysadmin;     -- ベストプラクティス: SYSADMIN 配下に接続

-- -------------------------------------------------------------------------------------------------
-- [1-2] DB・スキーマの USAGE を付与（tb_101 ／ analytics スキーマ）
-- -------------------------------------------------------------------------------------------------
GRANT USAGE ON DATABASE tb_101 TO ROLE us_analyst;
GRANT USAGE ON SCHEMA tb_101.analytics TO ROLE us_analyst;

-- -------------------------------------------------------------------------------------------------
-- [1-3] 分析ビューとウェアハウスのみ付与（raw 層には権限を渡さない）
-- -------------------------------------------------------------------------------------------------
GRANT SELECT ON VIEW tb_101.analytics.customer_loyalty_metrics_v TO ROLE us_analyst;
GRANT SELECT ON VIEW tb_101.analytics.orders_v TO ROLE us_analyst;
GRANT USAGE, OPERATE ON WAREHOUSE tb_analyst_wh TO ROLE us_analyst;

-- -------------------------------------------------------------------------------------------------
-- [1-4] 自分のユーザーにロールを付与
-- -------------------------------------------------------------------------------------------------
SET my_user = CURRENT_USER();
GRANT ROLE us_analyst TO USER IDENTIFIER($my_user);

-- -------------------------------------------------------------------------------------------------
-- ▶ 確認ポイント: us_analyst で見えるもの
-- -------------------------------------------------------------------------------------------------
-- 付与された権限（USAGE・SELECT・WH のみ）
SHOW GRANTS TO ROLE us_analyst;

USE ROLE us_analyst;
USE WAREHOUSE tb_analyst_wh;

-- 国別の会員数 → 米国以外も含む 15 か国すべてが見える（US 46,300 / CA 28,302 …）
SELECT country, COUNT(*) AS members
FROM tb_101.analytics.customer_loyalty_metrics_v
GROUP BY country
ORDER BY members DESC;

-- 氏名・メール・電話番号 → 平文のまま見えてしまう
SELECT TOP 10 customer_id, first_name, last_name, e_mail, phone_number, city, country, total_sales
FROM tb_101.analytics.customer_loyalty_metrics_v;

-- 注文ビュー → 世界中のトラックの注文と、顧客の PII が JOIN されている
SELECT TOP 10 order_id, order_ts, truck_brand_name, primary_city, country, first_name, last_name, e_mail, order_total
FROM tb_101.analytics.orders_v
WHERE customer_id IS NOT NULL;

-- 考察: 分析ビューを渡しただけでは、15 か国分の PII が丸見え。
--       分析ビューは raw_pos.truck（トラックの国）と raw_customer.customer_loyalty（会員の国・PII）を JOIN して作られている。
--       ビューごとに対策するのではなく、データの源泉にさかのぼって制御する。
--         ・個人を特定できる列 → STEP 2 で特定し、STEP 3 のマスキングポリシーで隠す
--         ・担当外の国の行     → STEP 3 の行アクセスポリシーで絞る
-- 補足: Snowflake のデータは保存時・通信時ともに常に暗号化されている。その上にロールとポリシーを重ねる。


/*==================================================================================================
 STEP 2. 機微データの分類と管理                                             （スライド P107–P112）
   源泉 (raw) を自動分類し、どの列が PII かを特定して pii_type タグを付ける。
   タグの値（PII の種別）は、STEP 3 でマスク方法を出し分けるのに使う。
==================================================================================================*/

USE ROLE tb_data_steward;
USE WAREHOUSE tb_dev_wh;

-- -------------------------------------------------------------------------------------------------
-- [2-1] タグ governance.pii_type を作成
--       許容値: NAME / CONTACT / DOB / LOCATION
--       PROPAGATE = ON_DEPENDENCY: 源泉の列に付けたタグが、harmonized / analytics のビューの列にも自動で付く
-- -------------------------------------------------------------------------------------------------
CREATE TAG IF NOT EXISTS tb_101.governance.pii_type
    ALLOWED_VALUES 'NAME', 'CONTACT', 'DOB', 'LOCATION'
    PROPAGATE = ON_DEPENDENCY
    COMMENT = 'PII 種別。マスキング方法はこの値で決まる';

-- -------------------------------------------------------------------------------------------------
-- [2-2] 分類プロファイルを作成
--       auto_tag = true: 検出結果に応じてタグを自動付与する
-- -------------------------------------------------------------------------------------------------
CREATE SNOWFLAKE.DATA_PRIVACY.CLASSIFICATION_PROFILE IF NOT EXISTS
  tb_101.governance.tb_pii_classification_profile(
    {
      'minimum_object_age_for_classification_days': 0,   -- 作成直後のテーブルも分類対象にする
      'maximum_classification_validity_days': 30,
      'auto_tag': true
    });

-- -------------------------------------------------------------------------------------------------
-- [2-3] タグマップ (SET_TAG_MAP) を設定
--       検出されたセマンティックカテゴリ（システムタグ）→ pii_type タグ（カスタムタグ）の値
--       システムタグにはポリシーを付けられないため、カスタムタグに変換する
--         NAME → NAME ／ EMAIL・PHONE_NUMBER → CONTACT ／ DATE_OF_BIRTH → DOB ／ CITY・POSTAL_CODE → LOCATION
-- -------------------------------------------------------------------------------------------------
CALL tb_101.governance.tb_pii_classification_profile!SET_TAG_MAP(
  {'column_tag_map':[
    {'tag_name':'tb_101.governance.pii_type', 'tag_value':'NAME',     'semantic_categories':['NAME']},
    {'tag_name':'tb_101.governance.pii_type', 'tag_value':'CONTACT',  'semantic_categories':['EMAIL', 'PHONE_NUMBER']},
    {'tag_name':'tb_101.governance.pii_type', 'tag_value':'DOB',      'semantic_categories':['DATE_OF_BIRTH']},
    {'tag_name':'tb_101.governance.pii_type', 'tag_value':'LOCATION', 'semantic_categories':['CITY', 'POSTAL_CODE']}
  ]});

-- -------------------------------------------------------------------------------------------------
-- [2-4] 自動分類を実行 (SYSTEM$CLASSIFY)
--       源泉テーブル customer_loyalty を分類する（数秒〜数十秒かかります）
-- -------------------------------------------------------------------------------------------------
CALL SYSTEM$CLASSIFY('tb_101.raw_customer.customer_loyalty',
                     'tb_101.governance.tb_pii_classification_profile');

-- -------------------------------------------------------------------------------------------------
-- ▶ 確認ポイント: 列ごとの判定結果
-- -------------------------------------------------------------------------------------------------
-- Snowflake が判定したセマンティックカテゴリ / プライバシーカテゴリ（システムタグ）
SELECT column_name, tag_name, tag_value
FROM TABLE(tb_101.INFORMATION_SCHEMA.TAG_REFERENCES_ALL_COLUMNS(
           'tb_101.raw_customer.customer_loyalty', 'TABLE'))
WHERE tag_name IN ('SEMANTIC_CATEGORY', 'PRIVACY_CATEGORY')
ORDER BY column_name, tag_name;

-- タグマップにより自動で付いた pii_type タグ（apply_method = CLASSIFIED）
--   first_name / last_name → NAME、e_mail / phone_number → CONTACT、birthday_date → DOB、city → LOCATION
--   country は PII タグを付けず、STEP 3 の行の絞り込みに使う
SELECT column_name, tag_name, tag_value, apply_method
FROM TABLE(tb_101.INFORMATION_SCHEMA.TAG_REFERENCES_ALL_COLUMNS(
           'tb_101.raw_customer.customer_loyalty', 'TABLE'))
WHERE tag_name = 'PII_TYPE'
ORDER BY column_name;


/*==================================================================================================
 STEP 3. データ保護ポリシーの適用                                           （スライド P113–P116）
   列はマスキングポリシー（タグに付与）、行は行アクセスポリシー（テーブルに付与）で制御する。
   どちらも源泉にかけるため、harmonized / analytics のビューは修正不要。
   評価の順序: 行アクセスポリシーで行を絞ってから、マスキングポリシーで列を隠す。
==================================================================================================*/

USE ROLE tb_data_steward;
USE WAREHOUSE tb_dev_wh;

-- -------------------------------------------------------------------------------------------------
-- [3-1] マスキングポリシーを作成（列）
--       データ型ごとに 1 つ: pii_type_mask_string / pii_type_mask_date
--       SYSTEM$GET_TAG_ON_CURRENT_COLUMN で「その列に付いている pii_type の値」を見て、マスク方法を変える
-- -------------------------------------------------------------------------------------------------

-- 文字列用
CREATE MASKING POLICY IF NOT EXISTS tb_101.governance.pii_type_mask_string
    AS (v STRING) RETURNS STRING -> v;
ALTER MASKING POLICY tb_101.governance.pii_type_mask_string SET BODY ->
  CASE
    WHEN CURRENT_ROLE() <> 'US_ANALYST' THEN v                          -- 対象ロール以外は影響なし
    WHEN v IS NULL THEN NULL
    -- 連絡先: メールはドメインだけ、電話は下 4 桁だけ残す
    WHEN SYSTEM$GET_TAG_ON_CURRENT_COLUMN('tb_101.governance.pii_type') = 'CONTACT' AND CONTAINS(v, '@')
      THEN '****' || SUBSTR(v, POSITION('@' IN v))
    WHEN SYSTEM$GET_TAG_ON_CURRENT_COLUMN('tb_101.governance.pii_type') = 'CONTACT'
      THEN '***-****-' || RIGHT(REGEXP_REPLACE(v, '[^0-9]', ''), 4)
    -- 所在地: 地域分析に使うため市区町村は見せる（数字を含む郵便番号はマスク）
    WHEN SYSTEM$GET_TAG_ON_CURRENT_COLUMN('tb_101.governance.pii_type') = 'LOCATION' AND NOT REGEXP_LIKE(v, '.*[0-9].*')
      THEN v
    ELSE '****MASKED****'
  END;

-- 日付用: 誕生日は年だけ残す（年代分析は可能）
CREATE MASKING POLICY IF NOT EXISTS tb_101.governance.pii_type_mask_date
    AS (v DATE) RETURNS DATE -> v;
ALTER MASKING POLICY tb_101.governance.pii_type_mask_date SET BODY ->
  CASE
    WHEN CURRENT_ROLE() <> 'US_ANALYST' THEN v
    ELSE DATE_TRUNC('year', v)
  END;

-- -------------------------------------------------------------------------------------------------
-- [3-2] タグにポリシーを付与（ALTER TAG pii_type SET MASKING POLICY …）
--       タグが付いた列（伝播先のビューの列を含む）がすべて自動で保護される
--       すでに付いている場合はスキップ
-- -------------------------------------------------------------------------------------------------
EXECUTE IMMEDIATE $$
BEGIN
    ALTER TAG tb_101.governance.pii_type SET
        MASKING POLICY tb_101.governance.pii_type_mask_string,
        MASKING POLICY tb_101.governance.pii_type_mask_date;
EXCEPTION
    WHEN OTHER THEN RETURN 'スキップ（付与済みなら問題なし）: ' || SQLERRM;
END;
$$;

-- （途中確認）us_analyst → STEP 1 と同じクエリで、タグの値ごとに異なるマスク（まだ 15 か国分が見える）
USE ROLE us_analyst;
USE WAREHOUSE tb_analyst_wh;
SELECT TOP 10 customer_id, first_name, last_name, e_mail, phone_number, city, country, total_sales
FROM tb_101.analytics.customer_loyalty_metrics_v;

-- （途中確認）tb_data_engineer → 同じクエリを実行しても、これまでどおり PII は平文のまま見える
USE ROLE tb_data_engineer;
USE WAREHOUSE tb_de_wh;
SELECT TOP 10 customer_id, first_name, last_name, e_mail, phone_number, city, country, total_sales
FROM tb_101.analytics.customer_loyalty_metrics_v;

-- -------------------------------------------------------------------------------------------------
-- [3-3] 行アクセスポリシーを作成（行）
--       対応表 country_access_map（ロール → 見てよい国）に US_ANALYST → United States を登録し、
--       country_rap は「対応表にある国だけ TRUE」を返す。担当国が増えたら対応表に行を足すだけ。
-- -------------------------------------------------------------------------------------------------
USE ROLE tb_data_steward;
USE WAREHOUSE tb_dev_wh;

-- 対応表: ロール → 見てよい国
CREATE TABLE IF NOT EXISTS tb_101.governance.country_access_map (
    role_name STRING,
    country   STRING
) COMMENT = '行アクセスポリシーの対応表: ロールごとに見てよい国';

-- 再実行しても重複しないよう、入れ直す
DELETE FROM tb_101.governance.country_access_map WHERE role_name = 'US_ANALYST';
INSERT INTO tb_101.governance.country_access_map VALUES ('US_ANALYST', 'United States');

-- 行アクセスポリシー
--   ポリシーは所有者 (tb_data_steward) の権限で評価されるため、us_analyst に対応表の参照権限は不要
CREATE ROW ACCESS POLICY IF NOT EXISTS tb_101.governance.country_rap
    AS (c STRING) RETURNS BOOLEAN -> TRUE;
ALTER ROW ACCESS POLICY tb_101.governance.country_rap SET BODY ->
  CURRENT_ROLE() <> 'US_ANALYST'                                      -- 対象ロール以外は影響なし
  OR EXISTS (
      SELECT 1 FROM tb_101.governance.country_access_map m
      WHERE m.role_name = CURRENT_ROLE()
        AND m.country   = c
  );

-- -------------------------------------------------------------------------------------------------
-- [3-4] 源泉の 2 テーブルに付与: truck(country) と customer_loyalty(country)
--       1 つのポリシーを、国の列を持つ 2 つの源泉（トラックと会員）に付ける
--       → 注文ビュー (orders_v) は truck を JOIN しているため、ビューを修正せずに米国の注文だけになる
-- -------------------------------------------------------------------------------------------------

-- スチュワードがトラックのテーブルにポリシーを付けられるよう、raw_pos スキーマの USAGE を付与
-- （データの参照権限は渡さない。ポリシーの適用は APPLY ROW ACCESS POLICY 権限で行う）
USE ROLE securityadmin;
GRANT USAGE ON SCHEMA tb_101.raw_pos TO ROLE tb_data_steward;

-- すでに付いている場合はスキップ
USE ROLE tb_data_steward;
EXECUTE IMMEDIATE $$
BEGIN
    ALTER TABLE tb_101.raw_pos.truck ADD ROW ACCESS POLICY tb_101.governance.country_rap ON (country);
EXCEPTION
    WHEN OTHER THEN RETURN 'スキップ（付与済みなら問題なし）: ' || SQLERRM;
END;
$$;
EXECUTE IMMEDIATE $$
BEGIN
    ALTER TABLE tb_101.raw_customer.customer_loyalty ADD ROW ACCESS POLICY tb_101.governance.country_rap ON (country);
EXCEPTION
    WHEN OTHER THEN RETURN 'スキップ（付与済みなら問題なし）: ' || SQLERRM;
END;
$$;

-- -------------------------------------------------------------------------------------------------
-- ▶ 確認ポイント: ロールごとの見え方
--                    us_analyst                          tb_data_engineer
--     国別の会員数   United States のみ（46,300）        15 か国
--     メール・電話   ****@ymail.com / ***-****-1987      平文
--     氏名           ****MASKED****                      平文
--     注文ビュー     米国トラックの注文のみ              全世界
-- -------------------------------------------------------------------------------------------------
USE ROLE us_analyst;
USE WAREHOUSE tb_analyst_wh;

-- 国別の会員数 → STEP 1 と同じクエリで、United States だけになる
SELECT country, COUNT(*) AS members
FROM tb_101.analytics.customer_loyalty_metrics_v
GROUP BY country
ORDER BY members DESC;

-- 米国の会員だけ、PII はマスクされた状態で見える
SELECT TOP 10 customer_id, first_name, last_name, e_mail, phone_number, city, country, total_sales
FROM tb_101.analytics.customer_loyalty_metrics_v;

-- 注文ビュー → ビューを修正せずに、米国のトラックの注文だけ・PII はマスク
SELECT TOP 10 order_id, order_ts, truck_brand_name, primary_city, country, first_name, last_name, e_mail, order_total
FROM tb_101.analytics.orders_v
WHERE customer_id IS NOT NULL;

-- データエンジニア → us_analyst と同じクエリを実行しても、これまでどおり全世界のデータを生値で参照できる
--   （ETL・品質確認の業務に必要。ポリシーが制限するのは US_ANALYST のときだけ）
USE ROLE tb_data_engineer;
USE WAREHOUSE tb_de_wh;

-- 国別の会員数 → 15 か国すべて
SELECT country, COUNT(*) AS members
FROM tb_101.analytics.customer_loyalty_metrics_v
GROUP BY country
ORDER BY members DESC;

-- 氏名・メール・電話番号 → 平文
SELECT TOP 10 customer_id, first_name, last_name, e_mail, phone_number, city, country, total_sales
FROM tb_101.analytics.customer_loyalty_metrics_v;

-- 注文ビュー → 世界中のトラックの注文、PII は平文
SELECT TOP 10 order_id, order_ts, truck_brand_name, primary_city, country, first_name, last_name, e_mail, order_total
FROM tb_101.analytics.orders_v
WHERE customer_id IS NOT NULL;

-- 源泉テーブルを直接参照しても、同じく全世界・平文
SELECT country, COUNT(*) AS members
FROM tb_101.raw_customer.customer_loyalty
GROUP BY country
ORDER BY members DESC;

SELECT TOP 10 first_name, last_name, e_mail, phone_number, city, postal_code, birthday_date, country
FROM tb_101.raw_customer.customer_loyalty;

-- 発展: 担当国が増えたら、対応表に 1 行足すだけ（ポリシーもビューも変更不要）
-- USE ROLE tb_data_steward;
-- INSERT INTO tb_101.governance.country_access_map VALUES ('US_ANALYST', 'Canada');

-- 発展の問いかけ: 注文ビューの franchisee_first_name / franchisee_last_name（フランチャイズオーナーの氏名）は守るべき？
--   raw_pos.franchise を分類するとどうなるか、試してみよう。

-- 補足: ポリシーは AI 経由のクエリにも同じように効く。
--   Snowsight の CoCo パネルでロールを US_ANALYST にして「会員数を国別に教えて」と聞いても、米国だけ・PII はマスク済みで返る。


/*==================================================================================================
 STEP 4. 確かめる — どこに何のタグ / ポリシーが効いているか                    （スライド P117）
==================================================================================================*/

USE ROLE tb_data_steward;
USE WAREHOUSE tb_dev_wh;

-- 源泉の列に付いているタグ
SELECT column_name, tag_name, tag_value, apply_method
FROM TABLE(tb_101.INFORMATION_SCHEMA.TAG_REFERENCES_ALL_COLUMNS(
           'tb_101.raw_customer.customer_loyalty', 'TABLE'))
WHERE tag_name = 'PII_TYPE'
ORDER BY column_name;

-- 伝播: analytics のビューの列にも同じタグが付いている（apply_method = PROPAGATED）
USE ROLE tb_data_engineer;
SELECT column_name, tag_name, tag_value, apply_method
FROM TABLE(tb_101.INFORMATION_SCHEMA.TAG_REFERENCES_ALL_COLUMNS(
           'tb_101.analytics.customer_loyalty_metrics_v', 'TABLE'))
WHERE tag_name = 'PII_TYPE'
ORDER BY column_name;

-- 源泉のテーブルに効いているポリシー（タグ経由のマスキングと行アクセスポリシー）
USE ROLE tb_data_steward;
SELECT policy_name, policy_kind, ref_column_name, tag_name, policy_status
FROM TABLE(tb_101.INFORMATION_SCHEMA.POLICY_REFERENCES(
           ref_entity_name   => 'tb_101.raw_customer.customer_loyalty',
           ref_entity_domain => 'table'));

SELECT policy_name, policy_kind, ref_column_name, policy_status
FROM TABLE(tb_101.INFORMATION_SCHEMA.POLICY_REFERENCES(
           ref_entity_name   => 'tb_101.raw_pos.truck',
           ref_entity_domain => 'table'));


/*==================================================================================================
 STEP 5. クリーンアップ
   後続の章の前に必ず実行する（ポリシーは US_ANALYST 限定だが、環境を元に戻しておく）。
   付与を解除してから削除する順序に注意。繰り返し実行してもエラーにならないようにしている。
==================================================================================================*/

USE ROLE accountadmin;

-- 行アクセスポリシー（テーブルから外す → ポリシー削除 → 対応表削除）
-- 外す操作はポリシー名を解決するため、削除済み（2 回目以降のクリーンアップ）の場合はスキップする
EXECUTE IMMEDIATE $$
BEGIN
    ALTER TABLE tb_101.raw_pos.truck DROP ROW ACCESS POLICY tb_101.governance.country_rap;
EXCEPTION
    WHEN OTHER THEN RETURN 'スキップ（付いていなければ問題なし）: ' || SQLERRM;
END;
$$;
EXECUTE IMMEDIATE $$
BEGIN
    ALTER TABLE tb_101.raw_customer.customer_loyalty DROP ROW ACCESS POLICY tb_101.governance.country_rap;
EXCEPTION
    WHEN OTHER THEN RETURN 'スキップ（付いていなければ問題なし）: ' || SQLERRM;
END;
$$;
DROP ROW ACCESS POLICY IF EXISTS tb_101.governance.country_rap;
DROP TABLE IF EXISTS tb_101.governance.country_access_map;

-- マスキングポリシー（タグから外す → 削除）
EXECUTE IMMEDIATE $$
BEGIN
    ALTER TAG IF EXISTS tb_101.governance.pii_type UNSET
        MASKING POLICY tb_101.governance.pii_type_mask_string,
        MASKING POLICY tb_101.governance.pii_type_mask_date;
EXCEPTION
    WHEN OTHER THEN RETURN 'スキップ（削除済みなら問題なし）: ' || SQLERRM;
END;
$$;
DROP MASKING POLICY IF EXISTS tb_101.governance.pii_type_mask_string;
DROP MASKING POLICY IF EXISTS tb_101.governance.pii_type_mask_date;

-- 分類プロファイルとタグ（タグを削除すると、伝播先も含めて列に付いた参照が外れる）
DROP SNOWFLAKE.DATA_PRIVACY.CLASSIFICATION_PROFILE IF EXISTS tb_101.governance.tb_pii_classification_profile;
DROP TAG IF EXISTS tb_101.governance.pii_type;

-- STEP 3 で追加した権限と、STEP 1 で作成したロール
USE ROLE securityadmin;
REVOKE USAGE ON SCHEMA tb_101.raw_pos FROM ROLE tb_data_steward;

USE ROLE useradmin;
DROP ROLE IF EXISTS us_analyst;

-- セカンダリロールを元に戻す（ユーザーのデフォルトは ALL）
USE SECONDARY ROLES ALL;
