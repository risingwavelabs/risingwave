// Copyright 2024 RisingWave Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! This module contains the expression for computing the iceberg partition value.
//! spec ref: <https://iceberg.apache.org/spec/#partition-transforms>
use std::fmt::Formatter;
use std::str::FromStr;
use std::sync::Arc;

use anyhow::anyhow;
use iceberg::spec::{PrimitiveType, Transform, Type as IcebergType};
use iceberg::transform::{BoxedTransformFunction, create_transform_function};
use risingwave_common::array::arrow::{
    IcebergArrowConvert, IcebergCreateTableArrowConvert, arrow_schema_iceberg,
};
use risingwave_common::array::{ArrayRef, DataChunk};
use risingwave_common::ensure;
use risingwave_common::row::OwnedRow;
use risingwave_common::types::{DataType, Datum};
use risingwave_expr::expr::{
    BoxedExpression, ExpressionInfo, SyncExpression, SyncExpressionBoxExt,
};
use risingwave_expr::{ExprError, Result, build_function};
use thiserror_ext::AsReport;

pub struct IcebergTransform {
    child: Arc<dyn SyncExpression>,
    transform: BoxedTransformFunction,
    input_arrow_type: arrow_schema_iceberg::DataType,
    output_arrow_field: arrow_schema_iceberg::Field,
    return_type: DataType,
}

impl std::fmt::Debug for IcebergTransform {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergTransform")
            .field("child", &self.child)
            .field("return_type", &self.return_type)
            .finish()
    }
}

impl ExpressionInfo for IcebergTransform {
    fn return_type(&self) -> DataType {
        self.return_type.clone()
    }
}

impl SyncExpression for IcebergTransform {
    fn eval(&self, data_chunk: &DataChunk) -> Result<ArrayRef> {
        let array = self.child.eval(data_chunk)?;
        // Convert to arrow array
        let arrow_array = IcebergArrowConvert.to_arrow_array(&self.input_arrow_type, &array)?;
        // Transform
        let res_array = self.transform.transform(arrow_array).unwrap();
        // Convert back to array ref and return it
        Ok(Arc::new(IcebergArrowConvert.array_from_arrow_array(
            &self.output_arrow_field,
            &res_array,
        )?))
    }

    fn eval_row(&self, _row: &OwnedRow) -> Result<Datum> {
        Err(ExprError::Internal(anyhow!(
            "eval_row in iceberg_transform is not supported yet"
        )))
    }
}

#[build_function("iceberg_transform(varchar, any) -> any", type_infer = "unreachable")]
fn build(return_type: DataType, mut children: Vec<BoxedExpression>) -> Result<BoxedExpression> {
    let transform_type = {
        let datum = children[0].eval_const()?.unwrap();
        let str = datum.as_utf8();
        Transform::from_str(str).map_err(|_| ExprError::InvalidParam {
            name: "transform type in iceberg_transform",
            reason: format!("Fail to parse {str} as iceberg transform type").into(),
        })?
    };

    // For Identity and Void transform, we will use `InputRef` and const null in frontend,
    // so it should not reach here.
    assert!(!matches!(
        transform_type,
        Transform::Identity | Transform::Void
    ));

    // Check type:
    // 1. input type can be transform successfully
    // 2. return type is the same as the result type
    // Iceberg applies the transform to the stored type, for example string for `rw_int256`.
    let input_arrow_type = IcebergCreateTableArrowConvert::default()
        .to_arrow_field("", &children[1].return_type())?
        .data_type()
        .clone();
    let output_arrow_field = IcebergArrowConvert.to_arrow_field("", &return_type)?;
    let input_type = iceberg::arrow::arrow_type_to_type(&input_arrow_type).map_err(|err| {
        ExprError::InvalidParam {
            name: "input type in iceberg_transform",
            reason: format!(
                "Failed to convert input type to iceberg type, got error: {}",
                err.as_report()
            )
            .into(),
        }
    })?;
    let expect_res_type = transform_type.result_type(&input_type).map_err(
        |err| ExprError::InvalidParam {
            name: "input type in iceberg_transform",
            reason: format!(
                "Failed to get result type for transform type {:?} and input type {:?}, got error: {}",
                transform_type, input_type, err.as_report()
            )
            .into()
        })?;
    let actual_res_type = iceberg::arrow::arrow_type_to_type(
        &IcebergArrowConvert
            .to_arrow_field("", &return_type)?
            .data_type()
            .clone(),
    )
    .map_err(|err| ExprError::InvalidParam {
        name: "return type in iceberg_transform",
        reason: format!(
            "Failed to convert return type to iceberg type, got error: {}",
            err.as_report()
        )
        .into(),
    })?;

    ensure!(
        (expect_res_type == actual_res_type)
            ||
            // This is a confusing stuff.<https://github.com/apache/iceberg/pull/11749>
            (matches!(transform_type, Transform::Day) && matches!(actual_res_type, IcebergType::Primitive(PrimitiveType::Int))),
        ExprError::InvalidParam {
            name: "return type in iceberg_transform",
            reason: format!(
                "Expect return type {:?} but got {:?}, RisingWave return type is {:?}, input type is {:?}, transform type is {:?}",
                expect_res_type,
                actual_res_type,
                return_type,
                (input_type, input_arrow_type),
                transform_type
            )
            .into()
        }
    );

    let child = match children.remove(1) {
        BoxedExpression::Sync(child) => child,
        BoxedExpression::Async(_) => {
            return Err(ExprError::Internal(anyhow!(
                "async child in iceberg_transform is not supported"
            )));
        }
    };
    let transform = create_transform_function(&transform_type)
        .map_err(|err| ExprError::Internal(err.into()))?;
    Ok(IcebergTransform {
        child,
        transform,
        input_arrow_type,
        output_arrow_field,
        return_type,
    }
    .boxed())
}

#[cfg(test)]
mod test {
    use risingwave_common::array::{DataChunk, DataChunkTestExt};
    use risingwave_common::row::OwnedRow;
    use risingwave_common::types::{DataType, Int256};
    use risingwave_expr::expr::{
        InputRefExpression, LiteralExpression, SyncExpressionBoxExt, build_from_pretty, build_func,
    };
    use risingwave_pb::expr::expr_node::PbType;

    #[tokio::test]
    async fn test_bucket() {
        let (input, expected) = DataChunk::from_pretty(
            "i   i
             34  1373",
        )
        .split_column_at(1);
        let expr = build_from_pretty("(iceberg_transform:int4 bucket[2017]:varchar $0:int)");
        let res = expr.eval(&input).await.unwrap();
        assert_eq!(res, *expected.column_at(0));
    }

    #[tokio::test]
    async fn test_truncate() {
        let (input, expected) = DataChunk::from_pretty(
            "T         T
            iceberg   ice
            risingwave ris
            delta     del",
        )
        .split_column_at(1);
        let expr = build_from_pretty("(iceberg_transform:varchar truncate[3]:varchar $0:varchar)");
        let res = expr.eval(&input).await.unwrap();
        assert_eq!(res, *expected.column_at(0));
    }

    #[tokio::test]
    async fn test_truncate_int256() {
        let input = DataChunk::from_rows(
            &[OwnedRow::new(vec![Some(Int256::from(12345).into())])],
            &[DataType::Int256],
        );
        let expr = build_func(
            PbType::IcebergTransform,
            DataType::Varchar,
            vec![
                LiteralExpression::new(DataType::Varchar, Some("truncate[3]".into())).boxed(),
                InputRefExpression::new(DataType::Int256, 0).boxed(),
            ],
        )
        .unwrap();
        let res = expr.eval(&input).await.unwrap();
        assert_eq!(res.datum_at(0), Some("123".into()));
    }

    #[tokio::test]
    async fn test_year_month_day_hour() {
        let (input, expected) = DataChunk::from_pretty(
            "TZ                                  i i D i
            1970-01-01T00:00:00.000000000+00:00  0 0 1970-01-01 0
            1971-02-01T01:00:00.000000000+00:00  1 13 1971-02-01 9505
            1972-03-01T02:00:00.000000000+00:00  2 26 1972-03-01 18962
            1970-05-01T06:00:00.000000000+00:00  0 4 1970-05-01 2886
            1970-06-01T07:00:00.000000000+00:00  0 5 1970-06-01 3631",
        )
        .split_column_at(1);

        // year
        let expr = build_from_pretty("(iceberg_transform:int4 year:varchar $0:timestamptz)");
        let res = expr.eval(&input).await.unwrap();
        assert_eq!(res, *expected.column_at(0));

        // month
        let expr = build_from_pretty("(iceberg_transform:int4 month:varchar $0:timestamptz)");
        let res = expr.eval(&input).await.unwrap();
        assert_eq!(res, *expected.column_at(1));

        // day
        let expr = build_from_pretty("(iceberg_transform:int4 day:varchar $0:timestamptz)");
        let res = expr.eval(&input).await.unwrap();
        assert_eq!(res, *expected.column_at(2));

        // hour
        let expr = build_from_pretty("(iceberg_transform:int4 hour:varchar $0:timestamptz)");
        let res = expr.eval(&input).await.unwrap();
        assert_eq!(res, *expected.column_at(3));
    }
}
