from datetime import datetime

import pytest

from seafevents.repo_metadata.constants import (
    DurationFormatsType,
    FilterPredicateTypes as Predicate,
    FilterTermModifier as Modifier,
    FormulaResultType,
    METADATA_TABLE,
    PrivatePropertyKeys,
    PropertyTypes,
    TAGS_TABLE,
)
from seafevents.repo_metadata.view_data_sql import (
    SQLGenerator,
    SQLGeneratorOptionInvalidError,
    _filter2sql,
    _get_operator_by_type,
    sort_data_2_sql,
    view_data_2_sql,
)


TEXT = "' OR 1=1 --"
TAG = 'tag with "quotes"'
OPTIONS = {'options': [{'id': 'a', 'name': TEXT}, {'id': 'b', 'name': TAG}]}
TAG_DATA = {
    'results': [
        {TAGS_TABLE.columns.id.name: 'a', TAGS_TABLE.columns.name.name: TAG},
        {TAGS_TABLE.columns.id.name: 'b', TAGS_TABLE.columns.name.name: ''},
    ],
}


def filter_item(predicate, term, key='k', **kwargs):
    return {'column_key': key, 'filter_predicate': predicate, 'filter_term': term, **kwargs}


def column(column_type, data=None, key='k', name='field'):
    return {'key': key, 'name': name, 'type': column_type, 'data': data or {}}


def condition(column_type, predicate, term, data=None, **kwargs):
    operator_class = _get_operator_by_type(column_type)
    args = [column(column_type, data), filter_item(predicate, term, **kwargs)]
    if column_type == PropertyTypes.TAGS:
        args.append(TAG_DATA)
    return _filter2sql(operator_class(*args))


@pytest.mark.parametrize('term', [TEXT, '"', '*', '\\'])
@pytest.mark.parametrize('predicate,clause', [
    (Predicate.IS, '`field` = ?'),
    (Predicate.IS_NOT, '`field` <> ?'),
    (Predicate.IS_CURRENT_USER_ID, '`field` = ?'),
    (Predicate.CONTAINS, '`field` ilike ?'),
    (Predicate.NOT_CONTAIN, '`field` not ilike ?'),
])
def test_text_parameters(term, predicate, clause):
    value = f'%{term}%' if 'like' in clause else term
    assert condition(PropertyTypes.TEXT, predicate, term) == (clause, [value])


@pytest.mark.parametrize('predicate,clause', [
    (Predicate.CONTAINS, '`field` like ?'),
    (Predicate.NOT_CONTAIN, '`field` not like ?'),
])
def test_case_sensitive_text(predicate, clause):
    assert condition(PropertyTypes.TEXT, predicate, 'a\\b', case_sensitive=True) == (
        clause, ['%a\\b%'],
    )


def test_missing_current_user_id():
    assert condition(PropertyTypes.TEXT, Predicate.IS_CURRENT_USER_ID, '') == (
        '(`field`IS NULL AND `field` IS NOT NULL)', [],
    )


@pytest.mark.parametrize('column_type', [PropertyTypes.NUMBER, PropertyTypes.DURATION])
@pytest.mark.parametrize('predicate,operator', [
    (Predicate.EQUAL, '='),
    (Predicate.NOT_EQUAL, '<>'),
    (Predicate.LESS, '<'),
    (Predicate.LESS_OR_EQUAL, '<='),
    (Predicate.GREATER, '>'),
    (Predicate.GREATER_OR_EQUAL, '>='),
])
def test_numeric_comparisons(column_type, predicate, operator):
    for value, expected in [('42', 42), ('2.25', 2.25), (0, 0)]:
        clause, params = condition(column_type, predicate, value)
        assert (clause, params) == (f'`field` {operator} ?', [expected])
        assert type(params[0]) is type(expected)
    assert condition(column_type, predicate, '') == ('', [])


@pytest.mark.parametrize('column_type', [PropertyTypes.NUMBER, PropertyTypes.DURATION])
@pytest.mark.parametrize('term', ['1 OR 1=1', True, False, 'NaN', 'Inf', float('inf'), float('nan')])
def test_invalid_numeric_terms(column_type, term):
    with pytest.raises(SQLGeneratorOptionInvalidError):
        condition(column_type, Predicate.EQUAL, term)


@pytest.mark.parametrize('term,expected', [('1:02:03.5', 3723.5), ('-1：02', -3720), ('0:00', 0)])
def test_formatted_duration(term, expected):
    actual = condition(PropertyTypes.DURATION, Predicate.EQUAL, term, {
        'duration_format': DurationFormatsType.H_MM_SS_S,
    })
    assert actual == ('`field` = ?', [expected])
    assert type(actual[1][0]) is type(expected)


def test_invalid_formatted_duration():
    with pytest.raises(SQLGeneratorOptionInvalidError):
        condition(PropertyTypes.DURATION, Predicate.EQUAL, '1:02 OR 1=1', {
            'duration_format': DurationFormatsType.H_MM,
        })


@pytest.mark.parametrize('predicate,term,clause,params', [
    (Predicate.IS, 'a', '`field` = ?', [TEXT]),
    (Predicate.IS_NOT, 'b', '`field` <> ?', [TAG]),
    (Predicate.IS_ANY_OF, ['a', 'b'], '`field` in (?, ?)', [TEXT, TAG]),
    (Predicate.IS_NONE_OF, 'a', '`field` not in (?)', [TEXT]),
    (Predicate.IS_NONE_OF, [], '', []),
])
def test_single_select(predicate, term, clause, params):
    assert condition(PropertyTypes.SINGLE_SELECT, predicate, term, OPTIONS) == (clause, params)


@pytest.mark.parametrize('predicate,operator', [
    (Predicate.HAS_ANY_OF, 'in'),
    (Predicate.HAS_NONE_OF, 'has none of'),
    (Predicate.HAS_ALL_OF, 'has all of'),
    (Predicate.IS_EXACTLY, 'is exactly'),
])
@pytest.mark.parametrize('column_type,term,data,expected', [
    (PropertyTypes.MULTIPLE_SELECT, ['a', 'b'], OPTIONS, [TEXT, TAG]),
    (PropertyTypes.COLLABORATOR, [TEXT, 7], None, [TEXT, '7']),
    (PropertyTypes.TAGS, ['a', 'b', 'missing'], None, [TAG]),
])
def test_list_comparisons(predicate, operator, column_type, term, data, expected):
    placeholders = ', '.join(['?'] * len(expected))
    assert condition(column_type, predicate, term, data) == (f'`field` {operator} ({placeholders})', expected)
    assert condition(column_type, predicate, [], data) == ('', [])


def test_multiple_select_accepts_scalar_term():
    assert condition(PropertyTypes.MULTIPLE_SELECT, Predicate.HAS_ANY_OF, 'a', OPTIONS) == (
        '`field` in (?)', [TEXT],
    )


@pytest.mark.parametrize('predicate,term,clause,params', [
    (Predicate.IS, [TEXT, 7], '`field` = ?', [TEXT]),
    (Predicate.IS_NOT, 7, '`field` <> ?', ['7']),
    (Predicate.CONTAINS, [TEXT, 7], '`field` in (?, ?)', [TEXT, '7']),
    (Predicate.NOT_CONTAIN, TEXT, '`field` not in (?)', [TEXT]),
    (Predicate.INCLUDE_ME, [TEXT], '`field` = ?', [TEXT]),
])
def test_creator(predicate, term, clause, params):
    assert condition(PropertyTypes.CREATOR, predicate, term) == (clause, params)


def test_collaborator_include_me():
    assert condition(PropertyTypes.COLLABORATOR, Predicate.INCLUDE_ME, [TEXT]) == (
        '`field` in (?)', [TEXT],
    )


@pytest.mark.parametrize('predicate,clause,params', [
    (Predicate.IS, '`field` >= ? and `field` < ?', ['2024-02-29', '2024-03-01']),
    (Predicate.IS_BEFORE, '`field` < ? and `field` is not null', ['2024-02-29']),
    (Predicate.IS_AFTER, '`field` >= ? and `field` is not null', ['2024-03-01']),
    (Predicate.IS_ON_OR_BEFORE, '`field` <= ? and `field` is not null', ['2024-02-29']),
    (Predicate.IS_ON_OR_AFTER, '`field` >= ? and `field` is not null', ['2024-02-29']),
    (Predicate.IS_NOT, '(`field` >= ? or `field` <= ? or `field` is null)', ['2024-03-01', '2024-02-28']),
])
def test_date_comparisons(predicate, clause, params):
    assert condition(PropertyTypes.DATE, predicate, '2024-02-29', filter_term_modifier=Modifier.EXACT_DATE) == (
        clause, params,
    )


def test_date_within(monkeypatch):
    class FixedDatetime(datetime):
        @classmethod
        def today(cls):
            return cls(2024, 2, 29)

    monkeypatch.setattr('seafevents.repo_metadata.view_data_sql.datetime', FixedDatetime)
    assert condition(PropertyTypes.DATE, Predicate.IS_WITHIN, '', filter_term_modifier=Modifier.THIS_WEEK) == (
        '`field` >= ? and `field` <= ?', ['2024-02-26', '2024-03-03'],
    )
    assert condition(PropertyTypes.DATE, Predicate.IS_WITHIN, '', filter_term_modifier=Modifier.TODAY) == ('', [])


@pytest.mark.parametrize('term,expected', [
    (False, False), (0, False), ('0', False), (' false ', False), ('', False), (None, False),
    (True, True), (1, True), ('1', True), ('TRUE', True),
])
def test_checkbox(term, expected):
    clause, params = condition(PropertyTypes.CHECKBOX, Predicate.IS, term)
    assert clause == ('`field` = ?' if expected else '(`field` = ? or `field` is null)')
    assert len(params) == 1 and params[0] is expected


def test_invalid_checkbox():
    with pytest.raises(SQLGeneratorOptionInvalidError):
        condition(PropertyTypes.CHECKBOX, Predicate.IS, 'true OR 1=1')


@pytest.mark.parametrize('column_type', [PropertyTypes.TEXT, PropertyTypes.NUMBER, PropertyTypes.FILE])
def test_null_predicates(column_type):
    assert condition(column_type, Predicate.EMPTY, '') == ('`field` is null', [])
    assert condition(column_type, Predicate.NOT_EMPTY, '') == ('`field` is not null', [])


@pytest.mark.parametrize('array_type,array_data,predicate,term,clause,params', [
    (FormulaResultType.STRING, None, Predicate.IS, TEXT, '`field` = ?', [TEXT]),
    (FormulaResultType.BOOL, None, Predicate.IS, True, '`field` = ?', [True]),
    (PropertyTypes.SINGLE_SELECT, OPTIONS, Predicate.HAS_ANY_OF, 'a', '`field` in (?)', [TEXT]),
    (PropertyTypes.CREATOR, None, Predicate.HAS_ALL_OF, [TEXT], '`field` has all of (?)', [TEXT]),
    (FormulaResultType.NUMBER, None, Predicate.EQUAL, '2.25', '`field` = ?', [2.25]),
])
def test_array_delegates_to_operator(array_type, array_data, predicate, term, clause, params):
    assert condition(PropertyTypes.LINK, predicate, term, {
        'array_type': array_type, 'array_data': array_data,
    }) == (clause, params)


def test_view_sql_parameter_order():
    columns = [
        column(PropertyTypes.TAGS, key=PrivatePropertyKeys.TAGS, name='tags'),
        column(PropertyTypes.CHECKBOX, key=PrivatePropertyKeys.IS_DIR, name='directory'),
        column(PropertyTypes.TEXT, name='text'),
        column(PropertyTypes.CREATOR, key='creator', name='file creator'),
    ]
    view = {
        'basic_filters': [
            filter_item(Predicate.HAS_ANY_OF, ['a'], PrivatePropertyKeys.TAGS),
            filter_item(Predicate.IS, 'file', PrivatePropertyKeys.IS_DIR),
        ],
        'filters': [
            filter_item(Predicate.IS, ''),
            filter_item(Predicate.CONTAINS, TEXT),
            filter_item(Predicate.INCLUDE_ME, '', 'creator'),
        ],
        'filter_conjunction': ' oR ',
        'sorts': [{'column_key': 'k', 'sort_type': 'up'}],
    }
    params = {'tags_data': TAG_DATA, 'username': 'test user'}
    expected = (
        f'SELECT * FROM `{METADATA_TABLE.name}` WHERE '
        '(`tags` in (?) AND (`directory` = ? or `directory` is null)) AND '
        '(`text` ilike ? OR `file creator` = ?) ORDER BY `text` ASC LIMIT 5, 20',
        [TAG, False, f'%{TEXT}%', 'test user'],
    )
    assert view_data_2_sql(METADATA_TABLE, columns, view, '005', '20', params) == expected
    assert view_data_2_sql(METADATA_TABLE, columns, view, 5, 20, params) == expected
    assert sort_data_2_sql(METADATA_TABLE, columns, view['sorts']) == 'ORDER BY `text` ASC'


@pytest.mark.parametrize('conjunction', ['OR 1=1 OR', ') OR 1=1 --', None])
def test_invalid_filter_conjunction(conjunction):
    view = {'filter_conjunction': conjunction, 'filters': [filter_item(Predicate.IS, 'a')]}
    with pytest.raises(SQLGeneratorOptionInvalidError, match='filter_conjunction is invalid'):
        SQLGenerator(METADATA_TABLE, [column(PropertyTypes.TEXT)], view).to_sql()


@pytest.mark.parametrize('bound', ['start', 'limit'])
@pytest.mark.parametrize('value', [True, False, -1, '-1', 0.0, '1.5', '1 OR 1=1', []])
def test_invalid_limit_bounds(bound, value):
    with pytest.raises(SQLGeneratorOptionInvalidError, match=f'{bound} is invalid'):
        SQLGenerator(METADATA_TABLE, [], {}, **{bound: value}).to_sql()


@pytest.mark.parametrize('limit,expected', [(None, 100), ('', 100), (0, 100), ('0', 100)])
def test_limit_defaults(limit, expected):
    sql, params = SQLGenerator(METADATA_TABLE, [], {}, start=None, limit=limit).to_sql()
    assert sql.endswith(f' LIMIT 0, {expected}')
    assert params == []


def test_empty_filters_tolerates_empty_conjunction():
    sql, params = SQLGenerator(METADATA_TABLE, [], {'filters': [], 'filter_conjunction': ''}).to_sql()
    assert 'WHERE' not in sql
    assert params == []


def test_backtick_in_referenced_column_name_is_rejected():
    columns = [
        column(PropertyTypes.TEXT, key='ok', name='safe'),
        column(PropertyTypes.TEXT, key='bad', name='bad`name'),
    ]
    # Unreferenced column with backtick does not break unrelated sort/view
    assert sort_data_2_sql(METADATA_TABLE, columns, [{'column_key': 'ok'}]) == 'ORDER BY `safe` DESC'
    with pytest.raises(SQLGeneratorOptionInvalidError, match='column name is invalid'):
        sort_data_2_sql(METADATA_TABLE, columns, [{'column_key': 'bad'}])
    with pytest.raises(SQLGeneratorOptionInvalidError, match='column name is invalid'):
        SQLGenerator(METADATA_TABLE, columns, {'filters': [filter_item(Predicate.IS, 'x', key='bad')]}).to_sql()
