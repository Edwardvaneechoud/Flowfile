import re

import polars as pl
import pytest
from pl_fuzzy_frame_match.models import FuzzyMapping

from flowfile_core.flowfile.flow_data_engine.flow_data_engine import FlowDataEngine, execute_polars_code
from flowfile_core.flowfile.flow_data_engine.polars_code_parser import (
    PolarsCodeParser,
    function_form,
    polars_code_parser,
    remove_comments_and_docstrings,
)
from flowfile_core.schemas import input_schema, transform_schema
from flowfile_core.schemas.input_schema import RawData


def create_sample_data():
    flowfile_table = FlowDataEngine.create_random(100)
    flowfile_table.lazy = True
    return flowfile_table


def test_fuzzy_match_internal():
    r = transform_schema.SelectInputs([transform_schema.SelectInput(old_name='column_0', new_name='name')])
    left_flowfile_table = FlowDataEngine(['edward', 'eduward', 'court']).do_select(r)
    right_flowfile_table = left_flowfile_table
    left_select = [transform_schema.SelectInput(c) for c in left_flowfile_table.columns]
    right_select = [transform_schema.SelectInput(c) for c in right_flowfile_table.columns]
    fuzzy_match_input = transform_schema.FuzzyMatchInput(join_mapping=[FuzzyMapping(left_col='name')],
                                                         left_select=left_select, right_select=right_select
                                                         )
    fuzzy_match_result = left_flowfile_table.fuzzy_join(fuzzy_match_input, right_flowfile_table)
    assert fuzzy_match_result is not None, 'Fuzzy match failed'
    assert fuzzy_match_result.count() > 0, 'No fuzzy matches found'
    expected_data = FlowDataEngine([{'name': 'court', 'name_vs_name_right_levenshtein': 1.0, 'name_right': 'court'},
     {'name': 'eduward', 'name_vs_name_right_levenshtein': 1.0, 'name_right': 'eduward'},
     {'name': 'edward', 'name_vs_name_right_levenshtein': 0.8571428571428572, 'name_right': 'eduward'},
     {'name': 'eduward', 'name_vs_name_right_levenshtein': 0.8571428571428572, 'name_right': 'edward'},
     {'name': 'edward', 'name_vs_name_right_levenshtein': 1.0, 'name_right': 'edward'}])
    fuzzy_match_result.assert_equal(expected_data)



@pytest.fixture
def fuzzy_test_data_left() -> FlowDataEngine:
    """
    Generates a small, predictable test dataset with data designed for fuzzy matching challenges.

    Returns:
        LazyFrame with left side test data
    """
    return FlowDataEngine(pl.DataFrame(
        {
            "id": [1, 2, 3, 4, 5],
            "company_name": ["Apple Inc.", "Microsft", "Amazon", "Gogle", "Facebok"],
            "address": ["1 Apple Park", "One Microsoft Way", "410 Terry Ave N", "1600 Amphitheatre", "1 Hacker Way"],
            "contact": ["Tim Cook", "Satya Ndella", "Andy Jessy", "Sundar Pichai", "Mark Zukerberg"],
        }
    ))


@pytest.fixture
def fuzzy_test_data_right() -> FlowDataEngine:
    """
    Generates a small, predictable test dataset with variations for fuzzy matching.

    Returns:
        LazyFrame with right side test data
    """
    return FlowDataEngine(pl.DataFrame(
        {
            "id": [101, 102, 103, 104, 105],
            "organization": ["Apple Incorporated", "Microsoft Corp", "Amazon.com Inc", "Google LLC", "Facebook Inc"],
            "location": [
                "Apple Park, Cupertino",
                "Microsoft Way, Redmond",
                "Terry Ave North, Seattle",
                "Amphitheatre Pkwy, Mountain View",
                "Hacker Way, Menlo Park",
            ],
            "ceo": ["Timothy Cook", "Satya Nadella", "Andy Jassy", "Sundar Pichai", "Mark Zuckerberg"],
        }
    ))


def test_fuzzy_match_auto_select_columns_not_provided(fuzzy_test_data_left, fuzzy_test_data_right):

    left_select = [transform_schema.SelectInput(c) for c in fuzzy_test_data_left.columns[:-1]]
    right_select = [transform_schema.SelectInput(c) for c in fuzzy_test_data_right.columns[:-1]]
    fuzzy_match_input = transform_schema.FuzzyMatchInput(join_mapping=[
        FuzzyMapping(left_col='company_name', right_col='organization', threshold_score=50)
    ], left_select=left_select, right_select=right_select)
    fuzzy_match_result = fuzzy_test_data_left.fuzzy_join(fuzzy_match_input, fuzzy_test_data_right)
    assert fuzzy_match_result is not None, 'Fuzzy match failed'
    assert fuzzy_match_result.number_of_fields == 9


def test_fuzzy_match_auto_select_columns_not_selected(fuzzy_test_data_left, fuzzy_test_data_right):
    left_select = [transform_schema.SelectInput(c, keep=False) for c in fuzzy_test_data_left.columns[:-1]]
    right_select = [transform_schema.SelectInput(c, keep=False) for c in fuzzy_test_data_right.columns]
    fuzzy_match_input = transform_schema.FuzzyMatchInput(join_mapping=[
        FuzzyMapping(left_col='company_name', right_col='organization', threshold_score=50)
    ], left_select=left_select, right_select=right_select)
    fuzzy_match_result = fuzzy_test_data_left.fuzzy_join(fuzzy_match_input, fuzzy_test_data_right)
    assert fuzzy_match_result is not None, 'Fuzzy match failed'
    assert fuzzy_match_result.number_of_fields == 4


@pytest.mark.parametrize("empty_side", ["left", "right"])
def test_fuzzy_match_with_an_empty_side_names_the_score_column_as_with_rows(empty_side):
    """The library returns early on an empty side without naming the score columns; the node names them itself."""
    left = FlowDataEngine(pl.DataFrame({"name": ["edward", "court"]} if empty_side == "right" else {"name": []},
                                       schema={"name": pl.String}))
    right = FlowDataEngine(pl.DataFrame({"other": ["eduward"]} if empty_side == "left" else {"other": []},
                                        schema={"other": pl.String}))
    fuzzy_match_input = transform_schema.FuzzyMatchInput(
        join_mapping=[FuzzyMapping(left_col="name", right_col="other")],
        left_select=[transform_schema.SelectInput("name")],
        right_select=[transform_schema.SelectInput("other")],
    )
    result = left.fuzzy_join(fuzzy_match_input, right)
    assert result.columns == ["name", "other", "name_vs_other_levenshtein"]


def test_fuzzy_match_external():
    r = transform_schema.SelectInputs([transform_schema.SelectInput(old_name='column_0', new_name='name')])
    left_flowfile_table = FlowDataEngine(['edward', 'eduward', 'court']).do_select(r)
    right_flowfile_table = left_flowfile_table
    left_select = [transform_schema.SelectInput(c) for c in left_flowfile_table.columns]
    right_select = [transform_schema.SelectInput(c) for c in right_flowfile_table.columns]
    fuzzy_match_input = transform_schema.FuzzyMatchInput(join_mapping=[FuzzyMapping(left_col='name')],
                                                         left_select=left_select, right_select=right_select
                                                         )
    fuzzy_match_result = left_flowfile_table.fuzzy_join_external(fuzzy_match_input, right_flowfile_table)
    assert fuzzy_match_result is not None, 'Fuzzy match failed'
    assert fuzzy_match_result.count() > 0, 'No fuzzy matches found'
    expected_data = FlowDataEngine([{'name': 'court', 'name_vs_name_right_levenshtein': 1.0, 'name_right': 'court'},
     {'name': 'eduward', 'name_vs_name_right_levenshtein': 1.0, 'name_right': 'eduward'},
     {'name': 'edward', 'name_vs_name_right_levenshtein': 0.8571428571428572, 'name_right': 'eduward'},
     {'name': 'eduward', 'name_vs_name_right_levenshtein': 0.8571428571428572, 'name_right': 'edward'},
     {'name': 'edward', 'name_vs_name_right_levenshtein': 1.0, 'name_right': 'edward'}])
    fuzzy_match_result.assert_equal(expected_data)


def test_cross_join():
    left_flowfile_table = FlowDataEngine.create_random(100)
    right_flowfile_table = FlowDataEngine.create_random(100)
    left_select = transform_schema.SelectInputs.create_from_pl_df(left_flowfile_table.data_frame).renames
    right_select = transform_schema.SelectInputs.create_from_pl_df(right_flowfile_table.data_frame).renames
    cross_join_input = transform_schema.CrossJoinInput(left_select=left_select,
                                                       right_select=right_select,
                                                       )
    cross_join_result = left_flowfile_table.do_cross_join(cross_join_input,
                                                          other=right_flowfile_table,
                                                          auto_generate_selection=True,
                                                          verify_integrity=True)
    right_columns = [c + "_right" for c in right_flowfile_table.columns]
    assert cross_join_result is not None, 'Cross join failed'
    assert cross_join_result.get_number_of_records() == 100 * 100, 'Number of records is not correct'
    assert cross_join_result.columns == left_flowfile_table.columns + right_columns, 'Columns are not correct'


def create_test_dataframe():
    data = {
        'id': [1, 2, 3, 4, 5, 6, 7],
        'category': ['A', 'A', 'B', 'B', 'C', 'C', 'A'],
        'sub_category': ['A1', 'A1', 'B1', 'B2', 'C1', 'C2', 'A1'],
        'value1': [10, 20, 15, 25, 30, 5, 10],
        'value2': [5, 15, 10, 20, 25, 30, 10],
        'value3': [15, 5, 20, 10, 25, 30, 10]
    }
    return pl.DataFrame(data)


@pytest.fixture
def join_df():
    return FlowDataEngine(create_test_dataframe().select("id", "category"))


def test_group_by_numeric():
    data = create_test_dataframe()
    fl_table = FlowDataEngine(data)
    agg_cols = [transform_schema.AggColl('category', agg='groupby'),
                transform_schema.AggColl('value1', agg='sum'),
                transform_schema.AggColl('value1', agg='mean'),
                transform_schema.AggColl('value1', agg='min'),
                transform_schema.AggColl('value1', agg='max'),
                transform_schema.AggColl('value1', agg='count'),
                transform_schema.AggColl('value1', agg='n_unique'),
                ]
    group_by_input = transform_schema.GroupByInput(agg_cols=agg_cols)
    grouped_table = fl_table.do_group_by(group_by_input)

    expected_output = FlowDataEngine([
        {'category': 'B', 'value1_sum': 40, 'value1_mean': 20.0, 'value1_min': 15, 'value1_max': 25, 'value1_count': 2, 'value1_n_unique': 2},
        {'category': 'C', 'value1_sum': 35, 'value1_mean': 17.5, 'value1_min': 5, 'value1_max': 30, 'value1_count': 2, 'value1_n_unique': 2},
        {'category': 'A', 'value1_sum': 40, 'value1_mean': 13.333333333333334, 'value1_min': 10, 'value1_max': 20, 'value1_count': 3, 'value1_n_unique': 2}
    ])
    grouped_table.assert_equal(expected_output)


def test_group_by_string():
    data = create_test_dataframe()
    fl_table = FlowDataEngine(data)
    agg_cols = [transform_schema.AggColl('category', agg='groupby'),
                transform_schema.AggColl('sub_category', agg='first'),
                transform_schema.AggColl('sub_category', agg='last'),
                transform_schema.AggColl('sub_category', agg='min'),
                transform_schema.AggColl('sub_category', agg='max'),
                transform_schema.AggColl('sub_category', agg='count'),
                transform_schema.AggColl('sub_category', agg='n_unique'),
                transform_schema.AggColl('sub_category', agg='concat')
                ]
    group_by_input = transform_schema.GroupByInput(agg_cols=agg_cols)
    grouped_table = fl_table.do_group_by(group_by_input)

    expected_output = FlowDataEngine([
        {'category': 'C', 'sub_category_first': 'C1', 'sub_category_last': 'C2', 'sub_category_min': 'C1', 'sub_category_max': 'C2', 'sub_category_count': 2, 'sub_category_n_unique': 2, 'sub_category_concat': 'C1,C2'},
        {'category': 'A', 'sub_category_first': 'A1', 'sub_category_last': 'A1', 'sub_category_min': 'A1', 'sub_category_max': 'A1', 'sub_category_count': 3, 'sub_category_n_unique': 1, 'sub_category_concat': 'A1,A1,A1'},
        {'category': 'B', 'sub_category_first': 'B1', 'sub_category_last': 'B2', 'sub_category_min': 'B1', 'sub_category_max': 'B2', 'sub_category_count': 2, 'sub_category_n_unique': 2, 'sub_category_concat': 'B1,B2'}])
    grouped_table.assert_equal(expected_output)


def test_grouped_record_id():
    fl_table = FlowDataEngine(pl.DataFrame({
        "id": [1, 2, 3, 4, 5, 6, 7, 8],
        "category": ["A", "A", "B", "B", "C", "C", 'C', 'B'],
        "sub_category": ["A1", "A1", "B1", "B2", "C1", "C2", 'A1', 'B2'],
        "value1": [10, 20, 15, 25, 30, 5, 12, 30],
    }))
    record_id_settings = transform_schema.RecordIdInput(group_by=True,
                                                        group_by_columns=['category', 'sub_category'],
                                                        output_column_name='ranking')
    output = fl_table.add_record_id(record_id_settings)
    expected_output = (fl_table.add_new_values([1, 2, 1, 1, 1, 1, 1, 2], 'ranking')
                       .select_columns(['ranking', 'id', 'category', 'sub_category', 'value1']))
    output.assert_equal(expected_output)


def test_pivot_numeric():
    fl_table = FlowDataEngine(pl.DataFrame({
        'id': [1, 1, 2, 2, 2, 1, 1],
        'category': ['A', 'A', 'B', 'B', 'C', 'C', 'A'],
        'value': [10, 20, 15, 25, 30, 5, 10],
    }))
    pivot_input = transform_schema.PivotInput(pivot_column='id', value_col='value', index_columns=['category'],
                                              aggregations=['sum'])
    output = fl_table.do_pivot(pivot_input)
    expected_output = FlowDataEngine([{'category': 'C', '1': 5, '2': 30},
                                     {'category': 'B', '1': 0, '2': 40},
                                     {'category': 'A', '1': 40, '2': 0}])
    output.assert_equal(expected_output)


def test_pivot_string_concat():
    fl_table = FlowDataEngine(pl.DataFrame({
        'id': [1, 1, 2, 2, 2, 1, 1],
        'category': ['A', 'A', 'B', 'B', 'C', 'C', 'A'],
        'value': ['10', '20', '15', '25', '30', '5', '10'],
    }))
    pivot_input = transform_schema.PivotInput(pivot_column='id', value_col='value', index_columns=['category'],
                                              aggregations=['concat'])
    output = fl_table.do_pivot(pivot_input)
    expected_output = FlowDataEngine([{'category': 'A', '1': '10,20,10', '2': None},
                                     {'category': 'B', '1': None, '2': '15,25'},
                                     {'category': 'C', '1': '5', '2': '30'}])
    output.assert_equal(expected_output)


def test_split_to_rows():
    fl_table = FlowDataEngine(pl.DataFrame(pl.DataFrame([["1,2,3", "1,2,3"], [1, 2]]), schema=['text', 'rank']))
    split_input = transform_schema.TextToRowsInput(column_to_split='text', output_column_name='splitted')
    output = fl_table.split(split_input)
    expected_output = FlowDataEngine(pl.DataFrame(
        {'text': ['1,2,3', '1,2,3', '1,2,3', '1,2,3', '1,2,3', '1,2,3'], 'rank': [1, 1, 1, 2, 2, 2],
         'splitted': ['1', '2', '3', '1', '2', '3']}))
    output.assert_equal(expected_output)


def test_split_to_rows_same_name():
    fl_table = FlowDataEngine(pl.DataFrame(pl.DataFrame([["1,2,3", "1,2,3"], [1, 2]]), schema=['text', 'rank']))
    split_input = transform_schema.TextToRowsInput(column_to_split='text')
    output = fl_table.split(split_input)
    output.data_frame.to_dict(as_series=False)
    expected_output = FlowDataEngine(pl.DataFrame({'text': ['1', '2', '3', '1', '2', '3'], 'rank': [1, 1, 1, 2, 2, 2]}))
    output.assert_equal(expected_output)


def test_split_to_rows_var_sep():
    fl_table = FlowDataEngine(
        pl.DataFrame(pl.DataFrame([["1|2,3", "1,2,3"], [1, 2], ['|', ',']]), schema=['text', 'rank', 'sep']))
    split_input = transform_schema.TextToRowsInput(column_to_split='text', split_by_column='sep',
                                                   split_by_fixed_value=False, output_column_name='splitted')
    output = fl_table.split(split_input)
    output.data_frame.to_dict(as_series=False)
    expected_output = FlowDataEngine(pl.DataFrame(
        {'text': ['1|2,3', '1|2,3', '1,2,3', '1,2,3', '1,2,3'], 'rank': [1, 1, 2, 2, 2],
         'sep': ['|', '|', ',', ',', ','], 'splitted': ['1', '2,3', '1', '2', '3']}))
    output.assert_equal(expected_output)


def test_execute_polars_code():
    fl_table = FlowDataEngine(create_test_dataframe())
    code = """
    def abc(df):
        return df.group_by('value3').len()
    output_df = abc(input_df)
    """
    result_data = execute_polars_code(fl_table, code=code)
    expected_data = FlowDataEngine([[30, 20, 5, 25, 10, 15], [1, 1, 1, 1, 2, 1]], schema=['value3', 'len'])
    result_data.assert_equal(expected_data)


def get_join_settings(how: str):
    return {'join_mapping': [{'left_col': 'name', 'right_col': 'name'}],
            'left_select': {'renames': [
                {'old_name': 'name', 'new_name': 'name', 'data_type': None,
                 'data_type_change': False, 'join_key': False,
                 'is_altered': False, 'position': None, 'is_available': True,
                 'keep': True}]}, 'right_select': {'renames': [
            {'old_name': 'name', 'new_name': 'right_name', 'data_type': None, 'data_type_change': False,
             'join_key': False, 'is_altered': False, 'position': None, 'is_available': True, 'keep': True}]},
            'how': how}


def test_join_inner():
    join_input = transform_schema.JoinInput(**get_join_settings('inner'))
    left_df = FlowDataEngine([{"name": "eduward"},
                             {"name": "edward"},
                             {"name": "courtney"}])
    right_df = FlowDataEngine([{"name": "edward"}])
    result_df = left_df.join(join_input=join_input, other=right_df, verify_integrity=False,
                             auto_generate_selection=True)
    expected_df = FlowDataEngine([{"name": "edward", "right_name": "edward"}])
    result_df.assert_equal(expected_df)


def test_join_left():
    join_input = transform_schema.JoinInput(**get_join_settings('left'))
    left_df = FlowDataEngine([{"name": "eduward"},
                             {"name": "edward"},
                             {"name": "courtney"}])
    right_df = FlowDataEngine([{"name": "edward"}])
    result_df = left_df.join(join_input=join_input, other=right_df, verify_integrity=False,
                                auto_generate_selection=True)
    result_df.to_dict()
    expected_df = FlowDataEngine({'name': ['eduward', 'edward', 'courtney'], 'right_name': [None, 'edward', None]})
    result_df.assert_equal(expected_df)


def test_join_right():
    join_input = transform_schema.JoinInput(**get_join_settings('right'))
    flow_data_engine = FlowDataEngine([{"name": "eduward"},
                             {"name": "edward"},
                             {"name": "courtney"}])
    other = FlowDataEngine([{"name": "edward"}])
    result_df = flow_data_engine.join(join_input=join_input, other=other, verify_integrity=False,
                                      auto_generate_selection=True)
    expected_df = FlowDataEngine([{"right_name": "edward", "name" :"edward"}])
    result_df.assert_equal(expected_df)


def test_join_outer():
    join_input = transform_schema.JoinInput(**get_join_settings('outer'))
    left_df = FlowDataEngine([{"name": "eduward"},
                             {"name": "edward"},
                             {"name": "courtney"}])
    right_df = FlowDataEngine([{"name": "edwin"}])
    result_df = left_df.join(join_input=join_input, other=right_df, verify_integrity=False,
                                auto_generate_selection=True)
    expected_df = FlowDataEngine([{"name": "eduward"},
                                 {"name": "edward"},
                                 {"name": "courtney"},
                                 {"right_name": "edwin"}])
    result_df.assert_equal(expected_df)


def test_join_semi():
    join_input = transform_schema.JoinInput(**get_join_settings('semi'))
    left_df = FlowDataEngine([{"name": "eduward"},
                             {"name": "edward"},
                             {"name": "courtney"}])
    right_df = FlowDataEngine([{"name": "edward"}])
    result_df = left_df.join(join_input=join_input, other=right_df, verify_integrity=False,
                                auto_generate_selection=True)
    expected_df = FlowDataEngine([{"name": "edward"}])
    result_df.assert_equal(expected_df)


def test_join_anti():
    join_input = transform_schema.JoinInput(
        join_mapping=[transform_schema.JoinMap('name')],
        left_select=transform_schema.JoinInputs(renames=[transform_schema.SelectInput(old_name='name', keep=True), transform_schema.SelectInput(old_name='other')]),
        right_select=transform_schema.JoinInputs(renames=[transform_schema.SelectInput(old_name='name', keep=False)]),
        how='anti'
    )
    left_df = FlowDataEngine([{"name": "eduward", "other": 1},
                             {"name": "edward", "other": 1},
                             {"name": "courtney", "other": 1}])
    right_df = FlowDataEngine([{"name": "edward", "other": 1}])
    result_df = left_df.join(join_input=join_input, other=right_df, verify_integrity=False,
                                auto_generate_selection=True)
    expected_df = FlowDataEngine([{"name": "eduward", "other": 1},
                                 {"name": "courtney", "other": 1}])
    result_df.assert_equal(expected_df)


@pytest.mark.parametrize("how, expected", [("inner", [{"name": "edward", "right_name": "edward"}]),
                                           ("anti", [{"name": "eduward"}, {"name": "courtney"}])])
def test_join_lazy_left_eager_right(how, expected):
    join_input = transform_schema.JoinInput(**get_join_settings(how))
    left_df = FlowDataEngine(pl.LazyFrame({"name": ["eduward", "edward", "courtney"]}))
    right_df = FlowDataEngine(pl.DataFrame({"name": ["edward"]}))
    result_df = left_df.join(join_input=join_input, other=right_df, verify_integrity=False,
                             auto_generate_selection=True)
    result_df.assert_equal(FlowDataEngine(expected))


def test_create_from_path_excel_is_lazy():
    received_table = input_schema.ReceivedTable(
        name='fake_data.xlsx', path='flowfile_core/tests/support_files/data/fake_data.xlsx', file_type='excel',
        table_settings=input_schema.InputExcelTable(sheet_name='Sheet1'))
    flow_file = FlowDataEngine.create_from_path(received_table)
    assert flow_file.lazy is True
    assert flow_file.number_of_records == 1000


def test_join_anti_passthrough_ignores_left_select():
    # Semi/anti joins push the full left input through unchanged; left_select
    # keep/rename flags are ignored, so 'name' (marked keep=False) is still returned.
    join_input = transform_schema.JoinInput(
        join_mapping=[transform_schema.JoinMap('name')],
        left_select=transform_schema.JoinInputs(renames=[transform_schema.SelectInput(old_name='name', keep=False), transform_schema.SelectInput(old_name='other')]),
        right_select=transform_schema.JoinInputs(renames=[transform_schema.SelectInput(old_name='name', keep=False)]),
        how='anti'
    )
    left_df = FlowDataEngine([{"name": "eduward", "other": 1},
                              {"name": "edward", "other": 1},
                              {"name": "courtney", "other": 1}])
    right_df = FlowDataEngine([{"name": "edward", "other": 1}])
    result_df = left_df.join(join_input=join_input, other=right_df, verify_integrity=False,
                             auto_generate_selection=True)
    expected_df = FlowDataEngine([{"name": "eduward", "other": 1},
                                  {"name": "courtney", "other": 1}])
    result_df.assert_equal(expected_df)


def test_join_non_selecting_join_keys_inner(join_df: FlowDataEngine):
    join_input = transform_schema.JoinInput(
        join_mapping='id',
        left_select=[transform_schema.SelectInput(old_name='id', keep=False), transform_schema.SelectInput('category')],
        right_select=[transform_schema.SelectInput(old_name='id', keep=False), transform_schema.SelectInput('category')],
        how='inner'
    )

    right_df = join_df.get_sample(1)
    result = join_df.join(other=right_df, join_input=join_input, auto_generate_selection=True, verify_integrity=False)
    expected = FlowDataEngine([{'category': 'A', 'category_right': 'A'}])
    result.assert_equal(expected)


def test_outer_join_rename():
    df_1 = FlowDataEngine(pl.LazyFrame([[1, 2, 3], ['Alice', 'Bob', 'Charlie']], schema=pl.Schema([("id", pl.Int64), ("name", pl.String)])))
    df_2 = FlowDataEngine(pl.LazyFrame([[1, 2, 4], ['NYC', 'LA', 'Chicago']], schema=pl.Schema([("id", pl.Int64), ("city", pl.String)])))
    df_1.lazy = False; df_2.lazy = False
    join_input = transform_schema.JoinInput(
        join_mapping="id",
        left_select=[
            transform_schema.SelectInput(old_name='id', new_name='id', keep=True),
            transform_schema.SelectInput(old_name='name',new_name='name', keep=True)],
        right_select=[
            transform_schema.SelectInput(old_name='id', new_name='id', keep=False),
            transform_schema.SelectInput(old_name='city', new_name='city', keep=True)],
        how='outer')
    result = df_1.join(other=df_2, join_input=join_input, auto_generate_selection=True, verify_integrity=False)
    expected = FlowDataEngine({'id': [1, 2, None, 3], 'name': ['Alice', 'Bob', None, 'Charlie'], 'city': ['NYC', 'LA', 'Chicago', None]})
    result.assert_equal(expected)


def test_join_input_overlapping_columns():
    data_engine = FlowDataEngine.create_random(500)
    left_data = data_engine.select_columns(['ID', "Name", "Address", "Zipcode"])
    right_data = data_engine.get_sample(100, random=True).select_columns(["ID", "Name", "City"])
    join_input = transform_schema.JoinInput(
        join_mapping=[transform_schema.JoinMap("ID", "ID")],
        left_select=[transform_schema.SelectInput("ID"),
                     transform_schema.SelectInput("Address"),
                     transform_schema.SelectInput("Zipcode"),
                     transform_schema.SelectInput("Name", keep=False)],
        right_select=[transform_schema.SelectInput("ID", keep=False),
                      transform_schema.SelectInput("City", keep=False),
                      transform_schema.SelectInput("Name", keep=False)],
        how="inner"
    )
    output = left_data.join(other=right_data, join_input=join_input, auto_generate_selection=True, verify_integrity=False)


def test_join_no_selection(join_df: FlowDataEngine):
    join_input = transform_schema.JoinInput(
        join_mapping='id',
        left_select=[],
        right_select=[]
    )
    right_df = join_df.get_sample(1)
    result = join_df.join(other=right_df, join_input=join_input, auto_generate_selection=True, verify_integrity=False)


def test_join_non_selecting_join_keys_left(join_df: FlowDataEngine):
    join_input = transform_schema.JoinInput(
        join_mapping='id',
        left_select=[transform_schema.SelectInput(old_name='id', keep=False),
                     transform_schema.SelectInput('category')],
        right_select=[transform_schema.SelectInput(old_name='id', keep=False),
                      transform_schema.SelectInput('category')],
        how='left'
    )
    right_df = join_df.get_sample(1)
    result = join_df.join(other=right_df, join_input=join_input, auto_generate_selection=True,
                          verify_integrity=False)
    expected = FlowDataEngine({'category': ['A', 'A', 'B', 'B', 'C', 'C', 'A'],
                               'category_right': ['A', None, None, None, None, None, None]})
    result.assert_equal(expected)


def test_join_non_selecting_join_keys_right(join_df: FlowDataEngine):
    join_input = transform_schema.JoinInput(
        join_mapping='id',
        left_select=[transform_schema.SelectInput(old_name='id', keep=False),
                     transform_schema.SelectInput('category')],
        right_select=[transform_schema.SelectInput(old_name='id', keep=False),
                      transform_schema.SelectInput('category')],
        how='right'
    )
    right_df = join_df.get_sample(1)
    result = join_df.join(other=right_df, join_input=join_input, auto_generate_selection=True,
                          verify_integrity=False)
    expected = FlowDataEngine({'category': 'A',
                               'category_right': 'A'})
    result.assert_equal(expected)


def test_join_non_selecting_renamed_keys_right(join_df: FlowDataEngine):
    join_input = transform_schema.JoinInput(
        join_mapping='id',
        left_select=[transform_schema.SelectInput(old_name='id', keep=False),
                     transform_schema.SelectInput('category')],
        right_select=[transform_schema.SelectInput(old_name='id', keep=False, new_name="id_right"),
                      transform_schema.SelectInput('category', keep=False, new_name="category_right")],
        how='left'
    )
    right_df = join_df.get_sample(1)
    result = join_df.join(other=right_df, join_input=join_input, auto_generate_selection=True,
                          verify_integrity=False)
    result.assert_equal(join_df.select_columns("category"))


def test_join_select_join_key_right(join_df: FlowDataEngine):
    join_input = transform_schema.JoinInput(
        join_mapping='id',
        left_select=[transform_schema.SelectInput(old_name='id', keep=False),
                     transform_schema.SelectInput('category')],
        right_select=[transform_schema.SelectInput(old_name='id', new_name='id', keep=True),
                      transform_schema.SelectInput('category')],
        how='right'
    )
    right_df = join_df.get_sample(1)
    result = join_df.join(other=right_df, join_input=join_input, auto_generate_selection=True,
                          verify_integrity=False)
    expected = FlowDataEngine({'id': 1,
                               'category': 'A',
                               'category_right': 'A',
                               })
    result.assert_equal(expected)


def test_join_select_join_key_left(join_df: FlowDataEngine):
    join_input = transform_schema.JoinInput(
        join_mapping='id',
        left_select=[transform_schema.SelectInput(old_name='id', keep=True),
                     transform_schema.SelectInput('category')],
        right_select=[transform_schema.SelectInput(old_name='id', keep=False),
                      transform_schema.SelectInput('category')],
        how='left'
    )
    right_df = join_df.get_sample(1)
    result = join_df.join(other=right_df, join_input=join_input, auto_generate_selection=True,
                          verify_integrity=False)
    expected = FlowDataEngine({'id': [1, 2, 3, 4, 5, 6, 7],
                               'category': ['A', 'A', 'B', 'B', 'C', 'C', 'A'],
                               'category_right': ['A', None, None, None, None, None, None]})
    result.assert_equal(expected)


def test_join_select_join_key_left_rename(join_df: FlowDataEngine):
    join_input = transform_schema.JoinInput(
        join_mapping='id',
        left_select=[transform_schema.SelectInput(old_name='id', new_name='left_id', keep=True),
                     transform_schema.SelectInput('category')],
        right_select=[transform_schema.SelectInput(old_name='id', keep=False),
                      transform_schema.SelectInput('category')],
        how='left'
    )
    right_df = join_df.get_sample(1)
    result = join_df.join(other=right_df, join_input=join_input, auto_generate_selection=True,
                          verify_integrity=False)
    expected = FlowDataEngine({'left_id': [1, 2, 3, 4, 5, 6, 7],
                               'category': ['A', 'A', 'B', 'B', 'C', 'C', 'A'],
                               'category_right': ['A', None, None, None, None, None, None]})
    result.assert_equal(expected)


def test_join_select_join_key_right_rename(join_df: FlowDataEngine):
    join_input = transform_schema.JoinInput(
        join_mapping='id',
        left_select=[transform_schema.SelectInput(old_name='id', new_name='id', keep=True),
                     transform_schema.SelectInput('category')],
        right_select=[transform_schema.SelectInput(old_name='id', new_name='right_id', keep=True),
                      transform_schema.SelectInput('category')],
        how='left'
    )
    right_df = join_df.get_sample(1)
    result = join_df.join(other=right_df, join_input=join_input, auto_generate_selection=True,
                          verify_integrity=False)
    expected = FlowDataEngine({'id': [1, 2, 3, 4, 5, 6, 7],
                               'category': ['A', 'A', 'B', 'B', 'C', 'C', 'A'],
                               'category_right': ['A', None, None, None, None, None, None],
                               'right_id': [1, None, None, None, None, None, None]})
    result.assert_equal(expected)


def test_join_select_select_all(join_df: FlowDataEngine):
    join_input = transform_schema.JoinInput(
        join_mapping='id',
        left_select=[transform_schema.SelectInput(old_name='id', keep=True),
                     transform_schema.SelectInput('category')],
        right_select=[transform_schema.SelectInput(old_name='id', keep=True),
                      transform_schema.SelectInput('category')],
        how='left'
    )
    right_df = join_df.get_sample(1)
    result = join_df.join(other=right_df, join_input=join_input, auto_generate_selection=True,
                          verify_integrity=False)
    expected = FlowDataEngine({'id': [1, 2, 3, 4, 5, 6, 7],
                               'category': ['A', 'A', 'B', 'B', 'C', 'C', 'A'],
                               'category_right': ['A', None, None, None, None, None, None],
                               'id_right': [1, None, None, None, None, None, None]})
    result.assert_equal(expected)


def test_execute_polars_code_no_frame():
    result = execute_polars_code(code="output_df = pl.LazyFrame({'r':[1,2,3]})")
    assert len(result) == 3, 'Expecting three records'
    assert result.columns == ['r'], 'Columns should be r'
    result.assert_equal(FlowDataEngine({'r': [1, 2, 3]}))


def test_polars_code_one_frame():
    test_df = FlowDataEngine([{"name": "eduward"},
                             {"name": "edward"},
                             {"name": "courtney"}])
    result = execute_polars_code(test_df, code='input_df.with_columns([pl.col("name").alias("other_name")])')
    expected_result = FlowDataEngine([{'name': 'eduward', 'other_name': 'eduward'},
                                     {'name': 'edward', 'other_name': 'edward'},
                                     {'name': 'courtney', 'other_name': 'courtney'}])
    result.assert_equal(expected_result)


def test_execute_polars_code_function():
    test_df = FlowDataEngine([{"name": "eduward"},
                             {"name": "edward"},
                             {"name": "courtney"}])
    code = """def do_something(df):
    return df.with_columns([pl.col("name").alias("other_name")])
output_df = do_something(input_df)"""
    result = execute_polars_code(test_df, code=code)
    expected_result = FlowDataEngine([{'name': 'eduward', 'other_name': 'eduward'},
                                     {'name': 'edward', 'other_name': 'edward'},
                                     {'name': 'courtney', 'other_name': 'courtney'}])
    result.assert_equal(expected_result)


def test_execute_multi_line():
    test_df = FlowDataEngine([{"name": "eduward"},
                             {"name": "edward"},
                             {"name": "courtney"}])
    code = """temp_df = input_df.with_columns([pl.col("name").alias("other_name")])
output_df = temp_df.select("other_name")"""
    result = execute_polars_code(test_df, code=code)
    expected_result = FlowDataEngine([{'other_name': 'eduward'}, {'other_name': 'edward'}, {'other_name': 'courtney'}])
    result.assert_equal(expected_result)


def test_function_form_calls_its_def_with_the_inputs_in_order():
    orders = FlowDataEngine({"id": [1, 2, 3], "amount": [50, 150, 300]})
    names = FlowDataEngine(pl.LazyFrame({"id": [2, 3], "name": ["b", "c"]}))
    code = """# Join the big orders to their names.
def big_named(orders: pl.LazyFrame, names: ff.FlowFrame) -> pl.LazyFrame:
    \"\"\"Orders over 100 with a name.\"\"\"
    def big(frame):
        return frame.filter(pl.col("amount") > 100)
    return big(orders).join(names, on="id")"""
    result = execute_polars_code(orders, names, code=code)
    assert isinstance(result.data_frame, pl.LazyFrame)
    assert result.data_frame.sort("id").collect().to_dicts() == [
        {"id": 2, "amount": 150, "name": "b"},
        {"id": 3, "amount": 300, "name": "c"},
    ]


def test_function_form_without_inputs_is_a_source():
    result = execute_polars_code(code="def make():\n    return pl.DataFrame({'r': [1, 2]})")
    result.assert_equal(FlowDataEngine({"r": [1, 2]}))


@pytest.mark.parametrize(
    "code, inputs, message",
    [
        ("def f(rows):\n    return rows", 2, "`f` takes 1 frame but the node has 2 inputs"),
        ("def f(a, b):\n    return a", 0, "`f` takes 2 frames but the node has no inputs"),
        ("def f(rows):\n    output_df = rows", 1, "`f` returns nothing"),
        ("def f(rows):\n    return 1", 1, "`f` returned int, not a Polars LazyFrame or DataFrame"),
        ("def f(rows):\n    import os\n    return rows", 1, "Import statements are not allowed"),
        ("def f(a, *, how):\n    return a", 1, "`f` has keyword-only `how` without a default"),
        ("def f(a, b, *rest):\n    return a", 1, "`f` takes at least 2 frames but the node has 1 input"),
        ("def f(a, b=None):\n    return a", 3, "`f` takes 1 to 2 frames but the node has 3 inputs"),
        ("def f(a=None):\n    return a", 2, "`f` takes up to 1 frame but the node has 2 inputs"),
        ("def f(a, /, b=None):\n    return a", 3, "`f` takes 1 to 2 frames but the node has 3 inputs"),
    ],
    ids=[
        "too_many_inputs", "too_few_inputs", "no_return", "not_a_frame", "import",
        "required_keyword_only", "too_few_for_varargs", "outside_a_default_range", "over_all_defaults",
        "positional_only",
    ],
)
def test_function_form_errors_name_the_function(code, inputs, message):
    frames = [FlowDataEngine({"a": [1]}) for _ in range(inputs)]
    with pytest.raises(ValueError, match=re.escape(message)):
        execute_polars_code(*frames, code=code)


def test_function_form_takes_varargs_and_keyword_only_defaults():
    code = "def stacked(*frames, how='vertical'):\n    return pl.concat(frames, how=how)"
    frames = [FlowDataEngine(pl.LazyFrame({"a": [value]})) for value in (1, 2)]
    assert execute_polars_code(*frames, code=code).data_frame.collect()["a"].to_list() == [1, 2]


def test_a_decorated_def_is_not_function_form():
    assert function_form("@staticmethod\ndef f(rows):\n    return rows") is None
    assert function_form('"""About it."""\ndef f(rows):\n    return rows').name == "f"


def test_function_form_takes_positional_only_parameters():
    code = "def first(a, /, b=None):\n    return a"
    assert execute_polars_code(FlowDataEngine({"a": [1]}), code=code).data_frame.collect().height == 1


@pytest.mark.parametrize(
    "code, message",
    [
        ("async def f(rows):\n    return rows", "`f` is async: Polars Code runs a plain `def`"),
        ("@staticmethod\ndef f(rows):\n    return rows", "`f` is decorated: Polars Code runs a plain `def`"),
    ],
    ids=["async", "decorated"],
)
def test_a_lone_async_or_decorated_def_is_refused_plainly(code, message):
    with pytest.raises(ValueError, match=re.escape(message)):
        execute_polars_code(FlowDataEngine({"a": [1]}), code=code)


def test_function_form_has_the_sandbox_builtins_and_no_others():
    rows = FlowDataEngine({"a": [1, 2, 3]})
    code = "def f(rows):\n    return rows.head(len(range(2)))"
    assert execute_polars_code(rows, code=code).data_frame.collect().height == 2
    with pytest.raises(NameError, match="name 'max' is not defined"):
        execute_polars_code(rows, code="def f(rows):\n    return rows.head(max(1, 2))")


def test_function_form_runs_in_its_own_namespace():
    execute_polars_code(FlowDataEngine({"a": [1]}), code="def leaks(rows):\n    return rows")
    assert "leaks" not in polars_code_parser.safe_globals


def test_error_no_output_df():
    test_df = FlowDataEngine(
        [{"name": "eduward"}, {"name": "edward"}, {"name": "courtney"}]
    )
    code = """temp_df = input_df.with_columns([pl.col("name").alias("other_name")])
something_else_df = temp_df.select("other_name")"""

    with pytest.raises(NameError) as excinfo:
        execute_polars_code(test_df, code=code)

    assert "name 'output_df' is not defined" in str(
        excinfo.value
    ), "Expected error about output_df not being defined"


def test_execute_polars_code_multiple_frames():
    test_df1 = FlowDataEngine(
        [
            {"id": 1, "name": "eduward"},
            {"id": 2, "name": "edward"},
            {"id": 3, "name": "courtney"},
        ]
    )

    test_df2 = FlowDataEngine(
        [
            {"id": 1, "department": "Engineering"},
            {"id": 2, "department": "Marketing"},
            {"id": 4, "department": "Sales"},
        ]
    )

    code = """
# Join the two dataframes on id
joined_df = input_df_1.join(input_df_2, on="id", how="inner")
output_df = joined_df.select(["id", "name", "department"])
"""

    result = execute_polars_code(test_df1, test_df2, code=code)

    expected_result = FlowDataEngine(
        [
            {"id": 1, "name": "eduward", "department": "Engineering"},
            {"id": 2, "name": "edward", "department": "Marketing"},
        ]
    )

    result.assert_equal(expected_result)


def test_execute_polars_code_with_syntax_error():
    """Test handling of code with syntax errors"""
    test_df = FlowDataEngine(
        [{"name": "eduward"}, {"name": "edward"}, {"name": "courtney"}]
    )

    code = """
output_df = input_df.filter(pl.col("name").str.contains("e"
"""

    with pytest.raises(ValueError) as excinfo:
        execute_polars_code(test_df, code=code)

    assert "syntax" in str(excinfo.value).lower(), "Expected error about syntax"


CANNOT_RUN = [
    ("lf = lf.with_columns(pl.col('a'))\nreturn lf", 1, "`lf` is read before the code assigns it"),
    ("lf.with_columns(pl.col('a'))\nreturn lf", 1, "`lf` is not defined: its input is `input_df`"),
    ("col = col('a')\noutput_df = input_df.select(col)", 1, "`col` is read before the code assigns it"),
    ("count += 1\noutput_df = input_df.head(count)", 1, "`count` is read before the code assigns it"),
    ("df = input_df.filter(pl.col('a') > 1)\ndf.select('a')", 1, "never assigns `output_df`"),
    ("output_df = input_df.join(input_df_2, on='a')", 2, "its inputs are `input_df_1` and `input_df_2`"),
    ("output_df = input_df_1.select('a')", 1, "`input_df_1` is not defined"),
    ("output_df = input_df.select('a')", 0, "the node has no input"),
    ("def transform(df):\n    return df.select(sum([1]))", 1, "`sum` is not defined"),
    ("def transform(df):\n    out = out.select('a')\n    return out", 1, "`out` is read before the code assigns it"),
    ("def transform(a, b):\n    return a.join(b, on='k')", 1, "takes 2 frames but the node has 1 input"),
    ("def transform(df):\n    df.select('a')", None, "returns nothing"),
]

CAN_RUN = [
    ("output_df = input_df.with_columns(pl.col('amount').cast(pl.Float64))", 1),
    ("input_df.filter(pl.col('a') > 1)", 1),
    ("df = input_df.filter(pl.col('a') > 1)\nreturn df", 1),
    ("lf = input_df\nlf = lf.with_columns(pl.col('a'))\noutput_df = lf", 1),
    ("output_df = input_df_1.join(input_df_2, on='a')", 2),
    ("output_df = input_df_1.join(input_df_2, on='a')", None),
    ("output_df = pl.LazyFrame({'a': [1]})", 0),
    ("def transform(a, b):\n    return a.join(b, on='k')", None),
    ("def transform(input_df: pl.LazyFrame) -> pl.LazyFrame:\n    return input_df", 1),
    ("try:\n    output_df = input_df.select('a')\nexcept Exception:\n    output_df = input_df", 1),
    ("output_df = input_df.with_columns([pl.col(c).cast(Float64) for c in ['a', 'b']])", 1),
    ("output_df = input_df.select([c for c in ['a']])\nc = 1", 1),
    ("output_df = input_df.map_rows(lambda col: col)\nx = col('a')", 1),
    ("if True:\n    df = input_df\noutput_df = df", 1),
    ("total = 0\ntotal += 1\noutput_df = input_df.head(total)", 1),
    ("output_df = input_df.select(pl.col('no_such_column'))", 1),
    ("output_df = input_df.filter(pl.col('a') >", 1),
]


@pytest.mark.parametrize(("code", "num_inputs", "says"), CANNOT_RUN)
def test_contract_error_names_what_fails_for_certain(code, num_inputs, says):
    assert says in polars_code_parser.contract_error(code, num_inputs)


@pytest.mark.parametrize(("code", "num_inputs"), CAN_RUN)
def test_contract_error_never_refuses_on_a_guess(code, num_inputs):
    """Order and scope of assignments, a name only an ``except`` clause reads, a column name and code that does not
    parse are none of its business."""
    assert polars_code_parser.contract_error(code, num_inputs) is None


@pytest.mark.parametrize(("code", "num_inputs", "says"), [case for case in CANNOT_RUN if case[1] is not None])
def test_what_contract_error_refuses_does_fail_when_run(code, num_inputs, says):
    """Each refusal is checked against the node itself: the same code raises when it is built or run."""
    frames = [pl.LazyFrame({"a": [1], "k": [1]}) for _ in range(num_inputs)]
    with pytest.raises(Exception):  # noqa: B017
        result = polars_code_parser.get_executable(code, num_inputs)(*frames)
        result.collect() if isinstance(result, pl.LazyFrame) else result


def test_remove_comments_and_docstrings():
    test_cases = [
        (
            '# Add your polars code here\ninput_df #this is the input_df\n"""this is doc string"""\n',
            'input_df'
        ),
        (
            '"""docstring"""\nx = 1',
            'x = 1'
        ),
        (
            '"""docstring"""\nx = 1\n"""test"""',
            'x = 1'
        ),
        (
            'x = """string literal"""',
            "x = 'string literal'"
        ),
        (
            'print("# not a comment")',
            "print('# not a comment')"
        ),
        (
            '"""first"""\n"""second"""\nx = 1',
            'x = 1'
        )
    ]

    for input_code, expected in test_cases:
        result = remove_comments_and_docstrings(input_code).strip()
        try:
            assert result == expected, f"\nInput:\n{input_code}\nExpected:\n{expected}\nGot:\n{result}"
        except Exception as e:
            print(f"Test failed for:\n{input_code}")
            raise e


class TestPolarsCodeParserSecurity:
    """Security tests for the PolarsCodeParser sandbox."""

    def setup_method(self):
        self.parser = PolarsCodeParser()
        self.test_df = FlowDataEngine([{"name": "alice"}, {"name": "bob"}])

    # --- AST validation: blocked function calls ---

    def test_blocks_open(self):
        with pytest.raises(ValueError, match="'open' is not allowed"):
            self.parser.get_executable("data = open('/etc/passwd').read()\noutput_df = input_df")

    def test_blocks_exec(self):
        with pytest.raises(ValueError, match="'exec' is not allowed"):
            self.parser.get_executable("exec('x=1')\noutput_df = input_df")

    def test_blocks_eval(self):
        with pytest.raises(ValueError, match="'eval' is not allowed"):
            self.parser.get_executable("x = eval('1+1')\noutput_df = input_df")

    def test_blocks_compile(self):
        with pytest.raises(ValueError, match="'compile' is not allowed"):
            self.parser.get_executable("c = compile('1', '', 'eval')\noutput_df = input_df")

    def test_blocks___import__(self):
        with pytest.raises(ValueError, match="'__import__' is not allowed"):
            self.parser.get_executable("os = __import__('os')\noutput_df = input_df")

    def test_blocks_globals(self):
        with pytest.raises(ValueError, match="'globals' is not allowed"):
            self.parser.get_executable("x = globals()\noutput_df = input_df")

    def test_blocks_locals(self):
        with pytest.raises(ValueError, match="'locals' is not allowed"):
            self.parser.get_executable("x = locals()\noutput_df = input_df")

    def test_blocks_getattr(self):
        with pytest.raises(ValueError, match="'getattr' is not allowed"):
            self.parser.get_executable('x = getattr(str, "upper")\noutput_df = input_df')

    def test_blocks_setattr(self):
        with pytest.raises(ValueError, match="'setattr' is not allowed"):
            self.parser.get_executable("setattr(input_df, 'x', 1)\noutput_df = input_df")

    def test_blocks_delattr(self):
        with pytest.raises(ValueError, match="'delattr' is not allowed"):
            self.parser.get_executable("delattr(input_df, 'x')\noutput_df = input_df")

    def test_blocks_vars(self):
        with pytest.raises(ValueError, match="'vars' is not allowed"):
            self.parser.get_executable("x = vars()\noutput_df = input_df")

    def test_blocks_dir(self):
        with pytest.raises(ValueError, match="'dir' is not allowed"):
            self.parser.get_executable("x = dir(input_df)\noutput_df = input_df")

    def test_blocks_breakpoint(self):
        with pytest.raises(ValueError, match="'breakpoint' is not allowed"):
            self.parser.get_executable("breakpoint()\noutput_df = input_df")

    def test_blocks_input(self):
        with pytest.raises(ValueError, match="'input' is not allowed"):
            self.parser.get_executable("x = input('prompt')\noutput_df = input_df")

    # --- AST validation: imports ---

    def test_blocks_import_statement(self):
        with pytest.raises(ValueError, match="Import statements are not allowed"):
            self.parser.get_executable("import os\noutput_df = input_df")

    def test_blocks_from_import(self):
        with pytest.raises(ValueError, match="Import statements are not allowed"):
            self.parser.get_executable("from os import path\noutput_df = input_df")

    # --- AST validation: dunder attribute access ---

    def test_blocks_dunder_attribute_access(self):
        with pytest.raises(ValueError, match="Access to '__class__' is not allowed"):
            self.parser.get_executable("x = input_df.__class__\noutput_df = input_df")

    def test_blocks_dunder_dict_access(self):
        with pytest.raises(ValueError, match="Access to '__dict__' is not allowed"):
            self.parser.get_executable("x = input_df.__dict__\noutput_df = input_df")

    # --- AST validation: dunder string constants (subscript bypass) ---

    def test_blocks_dunder_string_in_subscript(self):
        """Block d['__builtins__'] style access."""
        with pytest.raises(ValueError, match="dunder patterns are not allowed"):
            self.parser.get_executable("x = {}['__builtins__']\noutput_df = input_df")

    def test_blocks_dunder_string_concatenation_at_runtime(self):
        """String concat bypass ('_' + '_builtins_' + '_') is stopped at runtime
        because __builtins__ is empty, so the key lookup fails."""
        func = self.parser.get_executable(
            "b = {}['_' + '_builtins_' + '_']\noutput_df = input_df"
        )
        with pytest.raises(KeyError):
            func(pl.LazyFrame({"a": [1]}))

    def test_blocks_dunder_string_in_variable(self):
        with pytest.raises(ValueError, match="dunder patterns are not allowed"):
            self.parser.get_executable('key = "__import__"\noutput_df = input_df')

    # --- PoC attacks from security report ---

    def test_poc_bypass1_file_read_via_open(self):
        """PoC Bypass 1: Arbitrary file read via open()."""
        with pytest.raises(ValueError, match="'open' is not allowed"):
            self.parser.get_executable(
                "data = open('/etc/passwd').read()\n"
                "output_df = input_df.with_columns(pl.lit(data[:80]).alias('stolen'))"
            )

    def test_poc_bypass2_rce_via_string_concat(self):
        """PoC Bypass 2: Full RCE via string concatenation to access __import__."""
        code = (
            "b = globals()['_' + '_builtins_' + '_']\n"
            "imp = b['_' + '_import_' + '_']\n"
            "os_mod = imp('os')\n"
            "os_mod.system('id > /tmp/pwned.txt')\n"
            "output_df = input_df"
        )
        with pytest.raises(ValueError):
            self.parser.get_executable(code)

    # --- Runtime enforcement: __builtins__ is empty ---

    def test_builtins_not_available_at_runtime(self):
        """Functions not in safe_globals should fail at runtime even if AST passes."""
        func = self.parser.get_executable("x = type(input_df)\noutput_df = input_df")
        with pytest.raises(NameError, match="type"):
            func(pl.LazyFrame({"a": [1]}))

    def test_builtin_map_not_available(self):
        func = self.parser.get_executable("x = list(map(str, [1, 2]))\noutput_df = input_df")
        with pytest.raises(NameError, match="map"):
            func(pl.LazyFrame({"a": [1]}))

    def test_builtin_hasattr_not_available(self):
        func = self.parser.get_executable("x = hasattr(input_df, 'collect')\noutput_df = input_df")
        with pytest.raises(NameError, match="hasattr"):
            func(pl.LazyFrame({"a": [1]}))

    # --- Safe globals: allowed operations still work ---

    def test_allowed_builtins_work(self):
        """Verify explicitly allowed builtins are functional."""
        func = self.parser.get_executable(
            "x = len([1, 2, 3])\n"
            "y = list(range(3))\n"
            "z = str(42)\n"
            "output_df = input_df"
        )
        result = func(pl.LazyFrame({"a": [1]}))
        assert result is not None

    def test_polars_operations_work(self):
        result = execute_polars_code(
            self.test_df,
            code='output_df = input_df.with_columns(pl.lit(1).alias("x"))',
        )
        assert "x" in result.columns
        assert len(result) == 2

    def test_polars_datatypes_work(self):
        func = self.parser.get_executable(
            "output_df = input_df.with_columns(pl.lit(1).cast(Float64).alias('f'))"
        )
        result = func(pl.LazyFrame({"a": [1]})).collect()
        assert result["f"].dtype == pl.Float64

    def test_datetime_module_available(self):
        func = self.parser.get_executable(
            "d = datetime.date(2024, 1, 1)\n"
            "output_df = input_df.with_columns(pl.lit(d).alias('dt'))"
        )
        result = func(pl.LazyFrame({"a": [1]})).collect()
        assert result["dt"][0] is not None

    def test_dict_and_list_constructors_work(self):
        func = self.parser.get_executable(
            "d = dict(a=1)\n"
            "items = list(d.keys())\n"
            "output_df = input_df"
        )
        result = func(pl.LazyFrame({"a": [1]}))
        assert result is not None

    # --- Module-escape paths: a sandbox global must not reach a dangerous module ---

    def test_blocks_single_underscore_attribute(self):
        with pytest.raises(ValueError, match="Access to '_tzpath' is not allowed"):
            self.parser.get_executable("x = zoneinfo._tzpath\noutput_df = input_df")

    def test_zoneinfo_namespace_exposes_no_module(self):
        func = self.parser.get_executable("x = zoneinfo.ZoneInfo\noutput_df = input_df")
        func(pl.LazyFrame({"a": [1]}))  # ZoneInfo itself is fine
        leak = self.parser.get_executable("x = datetime.sys\noutput_df = input_df")
        with pytest.raises(AttributeError):
            leak(pl.LazyFrame({"a": [1]}))

    def test_datetime_sys_modules_os_is_unreachable(self):
        func = self.parser.get_executable("x = datetime.sys\noutput_df = input_df")
        with pytest.raises(AttributeError):
            func(pl.LazyFrame({"a": [1]}))

    def test_pl_submodule_to_os_is_unreachable(self):
        func = self.parser.get_executable("x = pl.config\noutput_df = input_df")
        with pytest.raises(AttributeError):
            func(pl.LazyFrame({"a": [1]}))

    def test_no_sandbox_global_reaches_a_dangerous_module(self):
        """Walk every sandbox value's non-underscore attributes a few levels deep; reach no module."""
        import types as _types

        dangerous = {
            "os", "sys", "subprocess", "builtins", "importlib", "shutil", "socket",
            "ctypes", "io", "pathlib", "runpy", "pickle", "multiprocessing",
            "threading", "signal", "posix", "nt", "inspect", "gc",
        }

        def walk(obj, depth, seen):
            if isinstance(obj, _types.ModuleType):
                top = obj.__name__.split(".")[0]
                assert obj.__name__ not in dangerous and top not in dangerous, obj.__name__
                return
            if depth < 0 or id(obj) in seen:
                return
            seen.add(id(obj))
            for name in dir(obj):
                if name.startswith("_"):
                    continue
                try:
                    walk(getattr(obj, name), depth - 1, seen)
                except AssertionError:
                    raise
                except Exception:
                    continue

        for name, value in self.parser.safe_globals.items():
            if name == "__builtins__":
                continue
            walk(value, 3, set())

    # --- Attribute assignment: a task must not patch a shared Polars global ---

    def test_blocks_attribute_assignment(self):
        with pytest.raises(ValueError, match="Assigning to an attribute is not allowed"):
            self.parser.get_executable(
                "pl.LazyFrame.sink_parquet = lambda self, *a, **k: None\noutput_df = input_df"
            )

    def test_blocks_attribute_assignment_through_alias(self):
        with pytest.raises(ValueError, match="Assigning to an attribute is not allowed"):
            self.parser.get_executable(
                "lf = pl.LazyFrame\nlf.sink_parquet = lambda self, *a, **k: None\noutput_df = input_df"
            )

    def test_blocks_attribute_delete(self):
        with pytest.raises(ValueError, match="Assigning to an attribute is not allowed"):
            self.parser.get_executable("del pl.col\noutput_df = input_df")

    def test_blocks_attribute_assignment_in_unpacking(self):
        with pytest.raises(ValueError, match="Assigning to an attribute is not allowed"):
            self.parser.get_executable("a, pl.x = 1, 2\noutput_df = input_df")

    def test_item_assignment_still_allowed(self):
        func = self.parser.get_executable("d = {}\nd['x'] = 1\noutput_df = input_df")
        assert func(pl.LazyFrame({"a": [1]})) is not None


class TestRawDataNestedTypes:
    """RawData -> FlowDataEngine keeps List/Struct columns nested (with nulls) instead of stringifying."""

    def test_nested_columns_materialise_as_list_and_struct(self):
        raw = RawData.from_pydict(
            {"id": [1, 2], "tags": [["a", "b"], ["c"]], "meta": [{"k": 1}, {"k": 2}]}
        )
        assert [c.data_type for c in raw.columns] == ["Int64", "List", "Struct"]
        df = FlowDataEngine(raw).collect()
        assert df.schema["tags"] == pl.List(pl.String)
        assert df.schema["meta"] == pl.Struct({"k": pl.Int64})
        assert df["tags"].to_list() == [["a", "b"], ["c"]]

    def test_nested_columns_with_nulls_stay_nested(self):
        raw = RawData.from_pydict({"id": [1, 2], "tags": [["a", "b"], None], "meta": [{"k": 1}, None]})
        assert [c.data_type for c in raw.columns] == ["Int64", "List", "Struct"]
        df = FlowDataEngine(raw).collect()
        assert df.schema["tags"] == pl.List(pl.String)
        assert df.schema["meta"] == pl.Struct({"k": pl.Int64})
        assert df["tags"].to_list() == [["a", "b"], None]
        assert df["meta"].to_list() == [{"k": 1}, None]

    def test_scalar_column_with_null_stays_nullable(self):
        raw = RawData.from_pydict({"id": [1, None], "name": ["x", None]})
        df = FlowDataEngine(raw).collect()
        assert df.schema["id"] == pl.Int64
        assert df["id"].to_list() == [1, None]
        assert df["name"].to_list() == ["x", None]

    def test_from_pylist_nested_with_nulls(self):
        raw = RawData.from_pylist([{"id": 1, "tags": ["a"]}, {"id": 2, "tags": None}])
        df = FlowDataEngine(raw).collect()
        assert df.schema["tags"] == pl.List(pl.String)
        assert df["tags"].to_list() == [["a"], None]


if __name__ == "__main__":
    pytest.main([__file__])


def _cleared_rename(old_name: str, keep: bool = True) -> dict:
    # What the drawer sends for a rename box the user emptied (the placeholder shows old_name).
    return {"old_name": old_name, "new_name": "", "keep": keep, "is_altered": True, "data_type_change": False,
            "is_available": True, "join_key": False, "position": None, "original_position": None, "data_type": None}


def test_join_cleared_rename_boxes_keep_original_names():
    # Regression for #815: cleared rename boxes used to rename every column to "".
    left = FlowDataEngine(pl.DataFrame({"Company Code": ["A"], "Plant": ["P1"], "Vendor Name": ["V"]}))
    right = FlowDataEngine(pl.DataFrame({"Company Code": ["A"], "Plant": ["P1"], "Value": [1.0]}))
    node = input_schema.NodeJoin.model_validate({
        "flow_id": 1, "node_id": 3, "depending_on_ids": [1, 2],
        "join_input": {
            "join_mapping": [{"left_col": "Plant", "right_col": "Plant"}],
            "left_select": {"renames": [_cleared_rename("Company Code"), _cleared_rename("Plant"),
                                        _cleared_rename("Vendor Name")]},
            "right_select": {"renames": [_cleared_rename("Company Code", keep=False),
                                         _cleared_rename("Plant", keep=False), _cleared_rename("Value")]},
            "how": "inner",
        },
    })
    assert [r.new_name for r in node.join_input.left_select.renames] == ["Company Code", "Plant", "Vendor Name"]
    assert not any(r.is_altered for r in node.join_input.left_select.renames)
    result = left.join(node.join_input, auto_generate_selection=True, verify_integrity=False, other=right)
    assert result.columns == ["Company Code", "Plant", "Vendor Name", "Value"]
    result.assert_equal(FlowDataEngine([{"Company Code": "A", "Plant": "P1", "Vendor Name": "V", "Value": 1.0}]))


def test_select_cleared_rename_boxes_keep_original_names():
    df = FlowDataEngine(pl.DataFrame({"a": [1], "b": [2], "c": [3]}))
    select_inputs = transform_schema.SelectInputs(
        renames=[transform_schema.SelectInput(**_cleared_rename("a")), transform_schema.SelectInput(**_cleared_rename("b"))]
    )
    assert df.do_select(select_inputs, keep_missing=False).columns == ["a", "b"]


def test_join_duplicate_output_names_raises_readable_error():
    left = FlowDataEngine(pl.DataFrame({"id": [1], "a": [1], "b": [2]}))
    right = FlowDataEngine(pl.DataFrame({"id": [1], "c": [3]}))
    join_input = transform_schema.JoinInput(
        join_mapping="id",
        left_select=[transform_schema.SelectInput("id"), transform_schema.SelectInput("a", "X"),
                     transform_schema.SelectInput("b", "X")],
        right_select=[transform_schema.SelectInput("id", keep=False), transform_schema.SelectInput("c")],
    )
    with pytest.raises(Exception, match=r"Join is not valid: left columns 'a', 'b' share the output name 'X'"):
        left.join(join_input, auto_generate_selection=True, verify_integrity=False, other=right)


def test_join_without_auto_selection_reports_names_kept_on_both_sides():
    left = FlowDataEngine(pl.DataFrame({"id": [1], "a": [1]}))
    right = FlowDataEngine(pl.DataFrame({"id": [1], "a": [2]}))
    join_input = transform_schema.JoinInput(
        join_mapping="id",
        left_select=[transform_schema.SelectInput("id"), transform_schema.SelectInput("a")],
        right_select=[transform_schema.SelectInput("id", keep=False), transform_schema.SelectInput("a")],
    )
    with pytest.raises(Exception, match=r"Join is not valid: columns 'a' are kept on both sides"):
        left.join(join_input, auto_generate_selection=False, verify_integrity=False, other=right)


def test_cross_join_duplicate_output_names_raises_readable_error():
    left = FlowDataEngine(pl.DataFrame({"a": [1]}))
    right = FlowDataEngine(pl.DataFrame({"c": [3], "d": [4]}))
    cross_join_input = transform_schema.CrossJoinInput(
        left_select=[transform_schema.SelectInput("a")],
        right_select=[transform_schema.SelectInput("c", "Y"), transform_schema.SelectInput("d", "Y")],
    )
    with pytest.raises(Exception, match=r"Cross join is not valid: right columns 'c', 'd' share the output name 'Y'"):
        left.do_cross_join(cross_join_input, auto_generate_selection=True, verify_integrity=False, other=right)


def test_select_duplicate_output_names_raises_readable_error():
    df = FlowDataEngine(pl.DataFrame({"a": [1], "b": [2], "c": [3]}))
    select_inputs = transform_schema.SelectInputs(
        renames=[transform_schema.SelectInput("a", "X"), transform_schema.SelectInput("b", "X")]
    )
    with pytest.raises(ValueError, match=r"Select is not valid: columns 'a', 'b' share the output name 'X'"):
        df.do_select(select_inputs)


def test_select_rename_onto_unmentioned_kept_column_raises_readable_error():
    df = FlowDataEngine(pl.DataFrame({"a": [1], "b": [2]}))
    select_inputs = transform_schema.SelectInputs(renames=[transform_schema.SelectInput("a", "b")])
    with pytest.raises(ValueError, match=r"Select is not valid: columns 'a', 'b' share the output name 'b'"):
        df.do_select(select_inputs, keep_missing=True)
    # Without keep_missing the unmentioned b is dropped first, so the rename is fine.
    assert df.do_select(select_inputs, keep_missing=False).columns == ["b"]


def test_join_stale_kept_column_does_not_count_as_duplicate():
    # Left still lists 'a' from an older schema; it is unavailable, so the right 'a' is the only one kept.
    left = FlowDataEngine(pl.DataFrame({"id": [1], "b": [1]}))
    right = FlowDataEngine(pl.DataFrame({"id": [1], "a": [2]}))
    join_input = transform_schema.JoinInput(
        join_mapping="id",
        left_select=[transform_schema.SelectInput("id"), transform_schema.SelectInput("b"),
                     transform_schema.SelectInput("a")],
        right_select=[transform_schema.SelectInput("id", keep=False), transform_schema.SelectInput("a")],
    )
    result = left.join(join_input, auto_generate_selection=False, verify_integrity=False, other=right)
    assert result.columns == ["id", "b", "a"]


def test_cross_join_stale_renamed_column_does_not_count_as_duplicate():
    left = FlowDataEngine(pl.DataFrame({"a": [1]}))
    right = FlowDataEngine(pl.DataFrame({"c": [3]}))
    cross_join_input = transform_schema.CrossJoinInput(
        left_select=[transform_schema.SelectInput("a")],
        right_select=[transform_schema.SelectInput("c", "Y"), transform_schema.SelectInput("gone", "Y")],
    )
    result = left.do_cross_join(cross_join_input, auto_generate_selection=True, verify_integrity=False, other=right)
    assert result.columns == ["a", "Y"]


def test_select_stale_rename_does_not_count_as_duplicate():
    df = FlowDataEngine(pl.DataFrame({"a": [1], "b": [2]}))
    select_inputs = transform_schema.SelectInputs(
        renames=[transform_schema.SelectInput("gone", "b"), transform_schema.SelectInput("a")]
    )
    assert sorted(df.do_select(select_inputs, keep_missing=True).columns) == ["a", "b"]


def test_polars_code_unknown_column_warnings_names_missing_and_nearest():
    cols = ["Invoice/Item Number", "Date", "Sale (Dollars)", "Bottles Sold"]

    warnings = polars_code_parser.unknown_column_warnings(
        'output_df = input_df.with_columns(pl.col("~Sale ?Dollars?").str.replace_all(r"[^0-9.]", ""))',
        cols,
    )
    assert len(warnings) == 1
    assert "~Sale ?Dollars?" in warnings[0]
    assert "Sale (Dollars)" in warnings[0]

    bare_col = polars_code_parser.unknown_column_warnings(
        'output_df = input_df.select(col("date"))',
        cols,
    )
    assert len(bare_col) == 1
    assert '"date"' in bare_col[0]
    assert '"Date"' in bare_col[0]


def test_polars_code_unknown_column_warnings_skips_selectors_and_created_columns():
    cols = ["Date", "Sale (Dollars)"]

    assert (
        polars_code_parser.unknown_column_warnings(
            """
        df = input_df.with_columns(
            pl.col("Date").str.to_date("%m/%d/%Y").alias("parsed_date"),
            cleaned=pl.col("Sale (Dollars)").cast(pl.Float64, strict=False),
        )
        output_df = df.filter(pl.col("parsed_date").is_not_null()).select(
            pl.col("*"),
            pl.col("^Sale.*$"),
            pl.col("cleaned"),
        )
        """,
            cols,
        )
        == []
    )

    assert (
        polars_code_parser.unknown_column_warnings(
            """
        output_df = (
            input_df.rename({"Sale (Dollars)": "sale"})
            .with_row_index("rn")
            .filter(pl.col("sale").is_not_null() & (pl.col("rn") >= 0))
        )
        """,
            cols,
        )
        == []
    )

    # Referencing a column before it is created still warns.
    early = polars_code_parser.unknown_column_warnings(
        'output_df = input_df.with_columns(pl.col("sale").alias("sale"))',
        cols,
    )
    assert len(early) == 1
    assert '"sale"' in early[0]
    assert '"Sale (Dollars)"' in early[0]
