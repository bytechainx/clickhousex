//! `ClickHouse` 协议线格式（wire）无损承载与边界校验原语。
//!
//! 本模块保持零内部依赖（不引入领域或数值类型仓），仅提供：
//! - [`RawNumericText`]：受检的规范十进制字符串载体，拒绝 `NaN`/`Inf`/科学计数法/空白，
//!   便于上层消费仓无损转换为定点数（如 `decimalx`）；
//! - [`validate_date32_bounds`]：拦截超出 `ClickHouse` `Date32`（`1900-01-01`..=`2299-12-31`）
//!   的日期，避免服务端静默钳位；
//! - [`parse_tab_separated_cells`]：`TabSeparated` 单行拆列，精确区分 `\N`（`None`）
//!   与空字符串（`Some("")`）。

use std::fmt;
use std::str::FromStr;

use crate::error::{ClickHouseError, ClickHouseResult};

/// `ClickHouse` `Date32` 支持的最小年份（含：`1900-01-01`）。
pub const DATE32_MIN_YEAR: i32 = 1900;
/// `ClickHouse` `Date32` 支持的最大年份（含：`2299-12-31`）。
pub const DATE32_MAX_YEAR: i32 = 2299;

/// 受检的规范十进制字符串载体。
///
/// 仅接受形如 `^-?[0-9]+(\.[0-9]+)?$` 的纯 ASCII 十进制字面量，
/// 明确拒绝 `NaN`、`Inf`、科学计数法（`e`/`E`）、正号前缀、孤立小数点与任何空白字符，
/// 保证 `ClickHouse` 精确数值可无损透传给上层消费仓。
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RawNumericText(String);

impl RawNumericText {
    /// 校验并构造规范十进制字符串载体。
    ///
    /// # Errors
    ///
    /// 输入为空、含空白字符、为 `NaN`/`Inf`、使用科学计数法或不符合十进制语法时返回
    /// [`ClickHouseError::Invalid`]。
    pub fn parse(raw: &str) -> ClickHouseResult<Self> {
        validate_canonical_decimal(raw)?;
        Ok(Self(raw.to_owned()))
    }

    /// 借用底层规范十进制字符串切片。
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// 消费载体并取出底层 `String`。
    #[must_use]
    pub fn into_inner(self) -> String {
        self.0
    }
}

impl AsRef<str> for RawNumericText {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl fmt::Display for RawNumericText {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for RawNumericText {
    type Err = ClickHouseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl TryFrom<&str> for RawNumericText {
    type Error = ClickHouseError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::parse(value)
    }
}

impl TryFrom<String> for RawNumericText {
    type Error = ClickHouseError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        validate_canonical_decimal(&value)?;
        Ok(Self(value))
    }
}

/// 校验字符串是否为规范十进制字面量（`^-?[0-9]+(\.[0-9]+)?$`）。
fn validate_canonical_decimal(raw: &str) -> ClickHouseResult<()> {
    if raw.is_empty() {
        return Err(ClickHouseError::Invalid(
            "十进制数值文本不能为空".to_owned(),
        ));
    }
    let body = raw.strip_prefix('-').unwrap_or(raw);
    if body.is_empty() {
        return Err(ClickHouseError::Invalid(
            "十进制数值文本不能仅含负号".to_owned(),
        ));
    }
    match body.split_once('.') {
        Some((int_part, frac_part)) => {
            if int_part.is_empty()
                || frac_part.is_empty()
                || !int_part.bytes().all(|b| b.is_ascii_digit())
                || !frac_part.bytes().all(|b| b.is_ascii_digit())
            {
                return Err(ClickHouseError::Invalid(
                    "非法十进制数值文本（禁止空白、科学计数法、NaN/Inf 或畸形小数点）".to_owned(),
                ));
            }
        }
        None => {
            if !body.bytes().all(|b| b.is_ascii_digit()) {
                return Err(ClickHouseError::Invalid(
                    "非法十进制数值文本（禁止空白、科学计数法、NaN/Inf 或非数字字符）".to_owned(),
                ));
            }
        }
    }
    Ok(())
}

/// 校验日期是否落在 `ClickHouse` `Date32` 合法边界内（`1900-01-01`..=`2299-12-31`）。
///
/// 同时验证公历月份与当月有效天数（含闰年规则），在写入前阻断 `ClickHouse` `Date32`
/// 的静默越界钳位。
///
/// # Errors
///
/// 年份早于 `1900` 或晚于 `2299`，或月/日不构成合法公历日期时返回
/// [`ClickHouseError::Invalid`]。
pub fn validate_date32_bounds(year: i32, month: u8, day: u8) -> ClickHouseResult<()> {
    if !(DATE32_MIN_YEAR..=DATE32_MAX_YEAR).contains(&year) {
        return Err(ClickHouseError::Invalid(format!(
            "Date32 年份 {year} 超出合法边界 {DATE32_MIN_YEAR}..={DATE32_MAX_YEAR}（禁止静默钳位）"
        )));
    }
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => {
            return Err(ClickHouseError::Invalid(format!(
                "Date32 月份非法: {month}（有效范围 1..=12）"
            )));
        }
    };
    if day == 0 || day > max_day {
        return Err(ClickHouseError::Invalid(format!(
            "Date32 日期非法: {year:04}-{month:02}-{day:02}（当月有效天数 1..={max_day}）"
        )));
    }
    Ok(())
}

/// 判断公历闰年（整百年需被 400 整除）。
const fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

/// 解析单行 `ClickHouse` `TabSeparated` 文本为可空单元格序列。
///
/// - 精确区分 SQL NULL 标记 `\N`（映射为 `None`）与空字符串 `""`（映射为 `Some("")`）；
/// - 若行尾带有 `\n` 或 `\r\n`，先剥离行尾换行符再按 `\t` 分列。
#[must_use]
pub fn parse_tab_separated_cells(line: &str) -> Vec<Option<String>> {
    let line = line.strip_suffix('\n').unwrap_or(line);
    let line = line.strip_suffix('\r').unwrap_or(line);
    line.split('\t')
        .map(|cell| {
            if cell == r"\N" {
                None
            } else {
                Some(cell.to_owned())
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raw_numeric_text_accepts_canonical_decimals() {
        for valid in [
            "0",
            "-0",
            "42",
            "-9876543210",
            "123.456",
            "-0.000000000000000001",
            "99999999999999999999999999999999999999.123456789012345678",
        ] {
            let parsed = RawNumericText::parse(valid).expect("规范十进制必须接受");
            assert_eq!(parsed.as_str(), valid);
            assert_eq!(parsed.to_string(), valid);
            assert_eq!(parsed.as_ref(), valid);
            let via_from_str: RawNumericText = valid.parse().expect("FromStr 必须接受");
            assert_eq!(via_from_str, parsed);
            let via_string = RawNumericText::try_from(valid.to_owned()).expect("TryFrom<String>");
            assert_eq!(via_string.into_inner(), valid);
        }
    }

    #[test]
    fn raw_numeric_text_rejects_non_canonical_inputs() {
        for invalid in [
            "",
            " ",
            " 123",
            "123 ",
            "123\n",
            "123\t",
            "NaN",
            "nan",
            "Inf",
            "-Inf",
            "Infinity",
            "-Infinity",
            "1e5",
            "1E-5",
            "1.23e+10",
            "+123",
            "-",
            ".",
            "-.",
            ".5",
            "5.",
            "1..2",
            "1.2.3",
            "--1",
            "1_000",
            "abc",
        ] {
            let err = RawNumericText::parse(invalid).expect_err("非法数值文本必须拒绝");
            assert!(
                matches!(err, ClickHouseError::Invalid(_)),
                "input={invalid:?}, err={err:?}"
            );
        }
    }

    #[test]
    fn date32_bounds_enforces_clickhouse_range_and_calendar() {
        // 边界通过
        validate_date32_bounds(1900, 1, 1).expect("1900-01-01 必须通过");
        validate_date32_bounds(2299, 12, 31).expect("2299-12-31 必须通过");
        validate_date32_bounds(2000, 2, 29).expect("2000 闰年 2 月 29 日必须通过");
        validate_date32_bounds(2024, 2, 29).expect("2024 闰年 2 月 29 日必须通过");

        // 边界外必拒（防静默钳位）
        for (y, m, d) in [
            (1899, 12, 31),
            (1869, 1, 1),
            (2300, 1, 1),
            (9999, 12, 31),
            (0, 1, 1),
            (-1, 1, 1),
        ] {
            let err = validate_date32_bounds(y, m, d).expect_err("越界 Date32 必须拒绝");
            assert!(
                matches!(err, ClickHouseError::Invalid(_)),
                "{y}-{m}-{d}: {err:?}"
            );
        }

        // 非法公历日期（含 1900 非闰年）
        for (y, m, d) in [
            (1900, 2, 29),
            (2100, 2, 29),
            (2200, 2, 29),
            (2023, 2, 29),
            (2024, 0, 1),
            (2024, 13, 1),
            (2024, 1, 0),
            (2024, 4, 31),
            (2024, 12, 32),
        ] {
            let err = validate_date32_bounds(y, m, d).expect_err("非法公历日期必须拒绝");
            assert!(
                matches!(err, ClickHouseError::Invalid(_)),
                "{y}-{m}-{d}: {err:?}"
            );
        }
    }

    #[test]
    fn parse_tab_separated_cells_distinguishes_null_from_empty_string() {
        assert_eq!(
            parse_tab_separated_cells("1\t\\N\t\tfoo\t\\N"),
            vec![
                Some("1".to_owned()),
                None,
                Some(String::new()),
                Some("foo".to_owned()),
                None,
            ]
        );
        assert_eq!(parse_tab_separated_cells(""), vec![Some(String::new())]);
        assert_eq!(parse_tab_separated_cells(r"\N"), vec![None]);
        assert_eq!(
            parse_tab_separated_cells("\t\\N\t\r\n"),
            vec![Some(String::new()), None, Some(String::new())]
        );
        // 双反斜杠 \\N 表示字面量而非 SQL NULL。
        assert_eq!(
            parse_tab_separated_cells(r"\\N"),
            vec![Some(r"\\N".to_owned())]
        );
    }
}
