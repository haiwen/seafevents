import logging
import math
import re
from datetime import datetime, timedelta

from dateutil.relativedelta import relativedelta

from seafevents.repo_metadata.constants import FilterPredicateTypes, FilterTermModifier, PropertyTypes, \
    DurationFormatsType, PrivatePropertyKeys, ViewType, FormulaResultType, TAGS_TABLE

logger = logging.getLogger(__name__)

class SQLGeneratorOptionInvalidError(Exception):
    pass


class DateTimeQueryInvalidError(Exception):
    def __init__(self, column_name):
        self.column_name = column_name


class ColumnFilterInvalidError(Exception):
    def __init__(self, column_name, column_type, filter_predicate, support_filter_predicates, msg):
        self.column_name = column_name
        self.column_type = column_type
        self.filter_predicate = filter_predicate
        self.support_filter_predicates = support_filter_predicates
        self.msg = msg


class Operator(object):

    def __init__(self, column, filter_item):
        self.column = column
        self.filter_item = filter_item

        self.column_name = ''
        self.filter_term = ''

        self.filter_predicate = ''
        self.filter_term_modifier = ''
        self.column_type = ''
        self.column_data = {}

        self.init()

    def init(self):
        self.column_name = self.column.get('name', '')
        self.column_type = self.column.get('type', '')
        self.column_data = self.column.get('data', {})
        self.filter_predicate = self.filter_item.get('filter_predicate', '')
        self.filter_term = self.filter_item.get('filter_term', '')
        self.filter_term_modifier = self.filter_item.get('filter_term_modifier', '')
        self.case_sensitive = self.filter_item.get('case_sensitive', False)

    def op_is(self):
        if not self.filter_term:
            return '', []
        return "`%s` = ?" % self.column_name, [str(self.filter_term)]

    def op_is_not(self):
        if not self.filter_term:
            return '', []
        return "`%s` <> ?" % self.column_name, [str(self.filter_term)]

    def op_contains(self):
        if not self.filter_term:
            return '', []
        comparison = 'like' if self.case_sensitive is True else 'ilike'
        return "`%s` %s ?" % (self.column_name, comparison), [f'%{self.filter_term}%']

    def op_does_not_contain(self):
        if not self.filter_term:
            return '', []
        comparison = 'not like' if self.case_sensitive is True else 'not ilike'
        return "`%s` %s ?" % (self.column_name, comparison), [f'%{self.filter_term}%']

    @staticmethod
    def _parse_number(value):
        if isinstance(value, bool) or not isinstance(value, (int, float, str)):
            raise SQLGeneratorOptionInvalidError('numeric filter term is invalid.')
        try:
            if isinstance(value, str):
                try:
                    value = int(value)
                except ValueError:
                    value = float(value)
            if math.isfinite(value):
                return value
        except (ValueError, OverflowError):
            pass
        raise SQLGeneratorOptionInvalidError('numeric filter term is invalid.')

    def _number_value(self):
        return self._parse_number(self.filter_term)

    def _compare_number(self, comparison):
        if not self.filter_term and self.filter_term != 0:
            return '', []
        return "`%s` %s ?" % (self.column_name, comparison), [self._number_value()]

    def _list_condition(self, comparison, values):
        if not values:
            return '', []
        placeholders = ', '.join(['?'] * len(values))
        return "`%s` %s (%s)" % (self.column_name, comparison, placeholders), values

    def op_equal(self):
        return self._compare_number('=')

    def op_not_equal(self):
        return self._compare_number('<>')

    def op_less(self):
        return self._compare_number('<')

    def op_less_or_equal(self):
        return self._compare_number('<=')

    def op_greater(self):
        return self._compare_number('>')

    def op_greater_or_equal(self):
        return self._compare_number('>=')

    def op_is_empty(self):
        return "`%s` is null" % self.column_name, []

    def op_is_not_empty(self):
        return "`%s` is not null" % self.column_name, []

    def op_is_current_user_id(self):
        if not self.filter_term:
            return "(`%s`IS NULL AND `%s` IS NOT NULL)" % (self.column_name, self.column_name), []
        return self.op_is()


class TextOperator(Operator):
    SUPPORT_FILTER_PREDICATE = [
        FilterPredicateTypes.CONTAINS,
        FilterPredicateTypes.NOT_CONTAIN,
        FilterPredicateTypes.IS,
        FilterPredicateTypes.IS_NOT,
        FilterPredicateTypes.EMPTY,
        FilterPredicateTypes.NOT_EMPTY,
        FilterPredicateTypes.IS_CURRENT_USER_ID,
    ]

    def __init__(self, column, filter_item):
        super(TextOperator, self).__init__(column, filter_item)

    def _escape(self, v):
        return str(v).replace("'", "''")

    def _is_parent_dir(self):
        return self.column_name == PrivatePropertyKeys.PARENT_DIR

    def op_is(self):
        if not self.filter_term:
            return ""

        if self._is_parent_dir() and isinstance(self.filter_term, list):
            conditions = []

            for t in self.filter_term:
                t = self._escape(t)

                conditions.append(
                    f"(`{self.column_name}` = '{t}' OR `{self.column_name}` LIKE '{t}/%')"
                )

            return "(%s)" % " OR ".join(conditions)

        return f"`{self.column_name}` = '{self._escape(self.filter_term)}'"

class NumberOperator(Operator):
    SUPPORT_FILTER_PREDICATE = [
        FilterPredicateTypes.EQUAL,
        FilterPredicateTypes.NOT_EQUAL,
        FilterPredicateTypes.GREATER,
        FilterPredicateTypes.GREATER_OR_EQUAL,
        FilterPredicateTypes.LESS,
        FilterPredicateTypes.LESS_OR_EQUAL,
        FilterPredicateTypes.EMPTY,
        FilterPredicateTypes.NOT_EMPTY,
    ]

    def __init__(self, column, filter_item):
        super(NumberOperator, self).__init__(column, filter_item)

    def _number_value(self):
        if self.column_type != PropertyTypes.DURATION or not isinstance(self.filter_term, str):
            return super()._number_value()

        parts = re.split('[:：]', self.filter_term)
        if len(parts) == 1:
            return super()._number_value()

        duration_format = self.column_data.get('duration_format')
        if duration_format == DurationFormatsType.H_MM:
            pattern = r'-?[0-9]+[:：][0-9]+'
        elif duration_format in (
            DurationFormatsType.H_MM_SS,
            DurationFormatsType.H_MM_SS_S,
            DurationFormatsType.H_MM_SS_SS,
            DurationFormatsType.H_MM_SS_SSS,
        ):
            pattern = r'-?[0-9]+[:：][0-9]+(?:[:：][0-9]+(?:\.[0-9]+)?)?'
        else:
            raise SQLGeneratorOptionInvalidError('duration filter term is invalid.')
        if not re.fullmatch(pattern, self.filter_term):
            raise SQLGeneratorOptionInvalidError('duration filter term is invalid.')

        hours = self._parse_number(parts[0].lstrip('-'))
        minutes = self._parse_number(parts[1])
        seconds = self._parse_number(parts[2]) if len(parts) == 3 else 0
        try:
            total = 3600 * hours + 60 * minutes + seconds
        except OverflowError:
            raise SQLGeneratorOptionInvalidError('duration filter term is invalid.')
        if self.filter_term.startswith('-'):
            total = -total
        return self._parse_number(total)


class SingleSelectOperator(Operator):
    SUPPORT_FILTER_PREDICATE = [
        FilterPredicateTypes.IS_ANY_OF,
        FilterPredicateTypes.IS_NONE_OF,
        FilterPredicateTypes.IS,
        FilterPredicateTypes.IS_NOT,
        FilterPredicateTypes.EMPTY,
        FilterPredicateTypes.NOT_EMPTY,
    ]

    def __init__(self, column, filter_item):
        super(SingleSelectOperator, self).__init__(column, filter_item)

    def _get_option_name_by_id(self, option_id):
        options = self.column.get('data', {}).get('options', [])
        for op in options:
            if op.get('id') == option_id:
                return op.get('name')
        raise SQLGeneratorOptionInvalidError('option is invalid.')

    def op_is(self):
        term = self._get_option_name_by_id(self.filter_term) if self.filter_term else ''
        if not term:
            return '', []
        return "`%s` = ?" % self.column_name, [str(term)]

    def op_is_not(self):
        term = self._get_option_name_by_id(self.filter_term) if self.filter_term else ''
        if not term:
            return '', []
        return "`%s` <> ?" % self.column_name, [str(term)]

    def _get_option_names(self):
        if not self.filter_term:
            return []
        terms = self.filter_term if isinstance(self.filter_term, list) else [self.filter_term]
        return [str(self._get_option_name_by_id(term)) for term in terms]

    def op_is_any_of(self):
        return self._list_condition('in', self._get_option_names())

    def op_is_none_of(self):
        return self._list_condition('not in', self._get_option_names())


class MultipleSelectOperator(Operator):
    SUPPORT_FILTER_PREDICATE = [
        FilterPredicateTypes.HAS_ANY_OF,
        FilterPredicateTypes.HAS_NONE_OF,
        FilterPredicateTypes.HAS_ALL_OF,
        FilterPredicateTypes.IS_EXACTLY,
        FilterPredicateTypes.EMPTY,
        FilterPredicateTypes.NOT_EMPTY,
    ]

    def __init__(self, column, filter_item):
        super(MultipleSelectOperator, self).__init__(column, filter_item)

    def _get_option_name_by_id(self, option_id):
        options = self.column.get('data', {}).get('options', [])
        if not options:
            return option_id
        for op in options:
            if op.get('id') == option_id:
                return op.get('name')
        raise SQLGeneratorOptionInvalidError('option is invalid')

    def _get_option_names(self):
        if not self.filter_term:
            return []
        terms = self.filter_term if isinstance(self.filter_term, list) else [self.filter_term]
        return [str(self._get_option_name_by_id(term)) for term in terms]

    def op_has_any_of(self):
        return self._list_condition('in', self._get_option_names())

    def op_has_none_of(self):
        return self._list_condition('has none of', self._get_option_names())

    def op_has_all_of(self):
        return self._list_condition('has all of', self._get_option_names())

    def op_is_exactly(self):
        return self._list_condition('is exactly', self._get_option_names())


class DateOperator(Operator):
    SUPPORT_FILTER_PREDICATE = [
        FilterPredicateTypes.IS,
        FilterPredicateTypes.IS_NOT,
        FilterPredicateTypes.IS_AFTER,
        FilterPredicateTypes.IS_BEFORE,
        FilterPredicateTypes.IS_ON_OR_BEFORE,
        FilterPredicateTypes.IS_ON_OR_AFTER,
        FilterPredicateTypes.EMPTY,
        FilterPredicateTypes.NOT_EMPTY,
        FilterPredicateTypes.IS_WITHIN,
    ]


    def __init__(self, column, filter_item):
        super(DateOperator, self).__init__(column, filter_item)

    def _get_end_day_of_month(self, year, month):
        days = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
        if year % 4 == 0 and (year % 100 != 0 or year % 400 == 0):
            days[1] = 29

        return days[month - 1]

    def _format_date(self, dt):
        if dt:
            return dt.strftime("%Y-%m-%d")

    def _other_date(self):
        filter_term_modifier = self.filter_term_modifier
        filter_term = self.filter_term
        today = datetime.today()
        year = today.year

        if filter_term_modifier == FilterTermModifier.TODAY:
            return today, None

        if filter_term_modifier == FilterTermModifier.TOMORROW:
            tomorrow = today + timedelta(days=1)
            return tomorrow, None

        if filter_term_modifier == FilterTermModifier.YESTERDAY:
            yesterday = today - timedelta(days=1)
            return yesterday, None

        if filter_term_modifier == FilterTermModifier.ONE_WEEK_AGO:
            one_week_ago = today - timedelta(days=7)
            return one_week_ago, None

        if filter_term_modifier == FilterTermModifier.ONE_WEEK_FROM_NOW:
            one_week_from_now = today + timedelta(days=7)
            return one_week_from_now, None

        if filter_term_modifier == FilterTermModifier.ONE_MONTH_AGO:
            one_month_ago = today - relativedelta(months=1)
            return one_month_ago, None

        if filter_term_modifier == FilterTermModifier.ONE_MONTH_FROM_NOW:
            one_month_from_now = today + relativedelta(months=1)
            return one_month_from_now, None

        if filter_term_modifier == FilterTermModifier.NUMBER_OF_DAYS_AGO:
            try:
                filter_term = int(filter_term)
            except:
                logger.debug("filter_term is invalid, please assign an integer value of days to filter_term")
                return None, None
            try:
                days_ago = today - timedelta(days=filter_term)
            except OverflowError:
                raise DateTimeQueryInvalidError(self.column_name)
            return days_ago, None

        if filter_term_modifier == FilterTermModifier.NUMBER_OF_DAYS_FROM_NOW:
            try:
                filter_term = int(filter_term)
            except:
                logger.debug("filter_term is invalid, please assign an integer value of days to filter_term")
                return None, None
            try:
                days_after = today + timedelta(days=filter_term)
            except OverflowError:
                raise DateTimeQueryInvalidError(self.column_name)
            return days_after, None

        if filter_term_modifier == FilterTermModifier.EXACT_DATE:
            try:
                return datetime.strptime(filter_term, "%Y-%m-%d").date(), None
            except ValueError:
                raise DateTimeQueryInvalidError(self.column_name)
            except:
                logger.debug("filter_term is invalid, please assign an date value to filter_term, such as YYYY-MM-DD")
                return None, None

        if filter_term_modifier == FilterTermModifier.THE_PAST_WEEK:
            week_day = today.isoweekday()  # 1-7
            start_date = today - timedelta(days=(week_day + 6))
            end_date = today - timedelta(days=week_day)
            return start_date, end_date

        if filter_term_modifier == FilterTermModifier.THIS_WEEK:
            week_day = today.isoweekday()
            start_date = today - timedelta(days=week_day - 1)
            end_date = today + timedelta(days=7 - week_day)
            return start_date, end_date

        if filter_term_modifier == FilterTermModifier.THE_NEXT_WEEK:
            week_day = today.isoweekday()
            start_date = today + timedelta(days=8 - week_day)
            end_date = today + timedelta(days=14 - week_day)
            return start_date, end_date

        if filter_term_modifier == FilterTermModifier.THE_PAST_MONTH:
            one_month_ago = today - relativedelta(months=1)
            one_month_ago_year = one_month_ago.year
            one_month_ago_month = one_month_ago.month
            one_month_age_end_day = self._get_end_day_of_month(one_month_ago_year, one_month_ago_month)
            start_date = datetime(one_month_ago_year, one_month_ago_month, 1)
            end_date = datetime(one_month_ago_year, one_month_ago_month, one_month_age_end_day)
            return start_date, end_date

        if filter_term_modifier == FilterTermModifier.THIS_MONTH:
            current_month = today.month
            current_year = today.year
            current_month_end_day = self._get_end_day_of_month(current_year, current_month)
            start_date = datetime(current_year, current_month, 1)
            end_date = datetime(current_year, current_month, current_month_end_day)
            return start_date, end_date

        if filter_term_modifier == FilterTermModifier.THE_NEXT_MONTH:
            next_month = today + relativedelta(months=1)
            next_month_year = next_month.year
            next_month_month = next_month.month
            next_month_end_day = self._get_end_day_of_month(next_month_year, next_month_month)
            start_date = datetime(next_month_year, next_month_month, 1)
            end_date = datetime(next_month_year, next_month_month, next_month_end_day)
            return start_date, end_date

        if filter_term_modifier == FilterTermModifier.THE_PAST_YEAR:
            last_year = year - 1
            start_date = datetime(last_year, 1, 1)
            end_date = datetime(last_year, 12, 31)
            return start_date, end_date

        if filter_term_modifier == FilterTermModifier.THIS_YEAR:
            start_date = datetime(year, 1, 1)
            end_date = datetime(year, 12, 31)
            return start_date, end_date

        if filter_term_modifier == FilterTermModifier.THE_NEXT_YEAR:
            next_year = year + 1
            start_date = datetime(next_year, 1, 1)
            end_date = datetime(next_year, 12, 31)
            return start_date, end_date

        if filter_term_modifier == FilterTermModifier.THE_NEXT_NUMBERS_OF_DAYS:
            try:
                filter_term = int(filter_term)
            except:
                logger.debug("filter_term is invalid, please assign an integer value of days to filter_term")
                return None, None
            try:
                end_date = today + timedelta(days=filter_term)
            except OverflowError:
                raise DateTimeQueryInvalidError(self.column_name)
            return today, end_date

        if filter_term_modifier == FilterTermModifier.THE_PAST_NUMBERS_OF_DAYS:
            try:
                filter_term = int(filter_term)
            except:
                logger.debug("filter_term is invalid, please assign an integer value of days to filter_term")
                return None, None
            try:
                start_date = today - timedelta(days=filter_term)
            except OverflowError:
                raise DateTimeQueryInvalidError(self.column_name)
            return start_date, today

        return None, None

    def is_need_filter_term(self):
        filter_term_modifier = self.filter_term_modifier
        if filter_term_modifier in [
            FilterTermModifier.NUMBER_OF_DAYS_AGO,
            FilterTermModifier.NUMBER_OF_DAYS_FROM_NOW,
            FilterTermModifier.THE_NEXT_NUMBERS_OF_DAYS,
            FilterTermModifier.THE_PAST_NUMBERS_OF_DAYS,
            FilterTermModifier.EXACT_DATE
        ]:
            return True
        return False

    def op_is(self):
        if self.is_need_filter_term() and not self.filter_term and self.filter_term != 0:
            return '', []
        date, _ = self._other_date()
        if not date:
            return '', []
        next_date = self._format_date(date + timedelta(days=1))
        target_date = self._format_date(date)
        return "`%s` >= ? and `%s` < ?" % (self.column_name, self.column_name), [target_date, next_date]

    def op_is_within(self):
        if self.is_need_filter_term() and not self.filter_term and self.filter_term != 0:
            return '', []
        start_date, end_date = self._other_date()
        if not start_date or not end_date:
            return '', []
        clause = "`%s` >= ? and `%s` <= ?" % (self.column_name, self.column_name)
        return clause, [self._format_date(start_date), self._format_date(end_date)]

    def op_is_before(self):
        if self.is_need_filter_term() and not self.filter_term and self.filter_term != 0:
            return '', []
        target_date, _ = self._other_date()
        if not target_date:
            return '', []
        clause = "`%s` < ? and `%s` is not null" % (self.column_name, self.column_name)
        return clause, [self._format_date(target_date)]

    def op_is_after(self):
        if self.is_need_filter_term() and not self.filter_term and self.filter_term != 0:
            return '', []
        target_date, _ = self._other_date()
        if not target_date:
            return '', []
        next_date = self._format_date(target_date + timedelta(days=1))
        return "`%s` >= ? and `%s` is not null" % (self.column_name, self.column_name), [next_date]

    def op_is_on_or_before(self):
        if self.is_need_filter_term() and not self.filter_term and self.filter_term != 0:
            return '', []
        target_date, _ = self._other_date()
        if not target_date:
            return '', []
        clause = "`%s` <= ? and `%s` is not null" % (self.column_name, self.column_name)
        return clause, [self._format_date(target_date)]

    def op_is_on_or_after(self):
        if self.is_need_filter_term() and not self.filter_term and self.filter_term != 0:
            return '', []
        target_date, _ = self._other_date()
        if not target_date:
            return '', []
        clause = "`%s` >= ? and `%s` is not null" % (self.column_name, self.column_name)
        return clause, [self._format_date(target_date)]

    def op_is_not(self):
        if self.is_need_filter_term() and not self.filter_term and self.filter_term != 0:
            return '', []
        target_date, _ = self._other_date()
        if not target_date:
            return '', []
        start_date = target_date - timedelta(days=1)
        end_date = target_date + timedelta(days=1)
        clause = "(`%s` >= ? or `%s` <= ? or `%s` is null)" % (self.column_name, self.column_name, self.column_name)
        return clause, [self._format_date(end_date), self._format_date(start_date)]


class CheckBoxOperator(Operator):
    SUPPORT_FILTER_PREDICATE = [
        FilterPredicateTypes.IS,
    ]

    def op_is(self):
        value = self.filter_term
        if isinstance(value, str):
            value = value.strip().lower()
        if value in ('', None, 0, '0', 'false'):
            return "(`%s` = ? or `%s` is null)" % (self.column_name, self.column_name), [False]
        if value in (1, '1', 'true'):
            return "`%s` = ?" % self.column_name, [True]
        raise SQLGeneratorOptionInvalidError('checkbox filter term is invalid.')


class CollaboratorOperator(Operator):
    SUPPORT_FILTER_PREDICATE = [
        FilterPredicateTypes.HAS_ALL_OF,
        FilterPredicateTypes.IS_EXACTLY,
        FilterPredicateTypes.EMPTY,
        FilterPredicateTypes.NOT_EMPTY,
        FilterPredicateTypes.HAS_ANY_OF,
        FilterPredicateTypes.HAS_NONE_OF,
        FilterPredicateTypes.INCLUDE_ME,
    ]

    def _get_collaborators(self):
        if not self.filter_term:
            return []
        terms = self.filter_term if isinstance(self.filter_term, list) else [self.filter_term]
        return [str(term) for term in terms]

    def op_has_any_of(self):
        return self._list_condition('in', self._get_collaborators())

    def op_has_all_of(self):
        return self._list_condition('has all of', self._get_collaborators())

    def op_has_none_of(self):
        return self._list_condition('has none of', self._get_collaborators())

    def op_is_exactly(self):
        return self._list_condition('is exactly', self._get_collaborators())

    def op_include_me(self):
        return self.op_has_any_of()


class CreatorOperator(Operator):
    SUPPORT_FILTER_PREDICATE = [
        FilterPredicateTypes.CONTAINS,
        FilterPredicateTypes.NOT_CONTAIN,
        FilterPredicateTypes.IS,
        FilterPredicateTypes.IS_NOT,
        FilterPredicateTypes.INCLUDE_ME,
    ]

    def _get_creators(self):
        if not self.filter_term:
            return []
        terms = self.filter_term if isinstance(self.filter_term, list) else [self.filter_term]
        return [str(term) for term in terms]

    def op_is(self):
        creators = self._get_creators()
        if not creators:
            return '', []
        return "`%s` = ?" % self.column_name, creators[:1]

    def op_is_not(self):
        creators = self._get_creators()
        if not creators:
            return '', []
        return "`%s` <> ?" % self.column_name, creators[:1]

    def op_contains(self):
        return self._list_condition('in', self._get_creators())

    def op_does_not_contain(self):
        return self._list_condition('not in', self._get_creators())

    def op_include_me(self):
        return self.op_is()


class FileOperator(Operator):
    SUPPORT_FILTER_PREDICATE = [
        FilterPredicateTypes.EMPTY,
        FilterPredicateTypes.NOT_EMPTY,
    ]
    def __init__(self, column, filter_item):
        super(FileOperator, self).__init__(column, filter_item)


class TagsOperator(Operator):
    SUPPORT_FILTER_PREDICATE = [
        FilterPredicateTypes.HAS_ANY_OF,
        FilterPredicateTypes.HAS_NONE_OF,
        FilterPredicateTypes.HAS_ALL_OF,
        FilterPredicateTypes.IS_EXACTLY,
    ]

    def __init__(self, column, filter_item, tags_data):
        super(TagsOperator, self).__init__(column, filter_item)
        self.tags_data = tags_data.get('results', [])

    def _get_tag_name_by_id(self, tag_id):
        if not self.tags_data:
            return ''
        for tag in self.tags_data:
            if tag.get(TAGS_TABLE.columns.id.name) == tag_id:
                return tag.get(TAGS_TABLE.columns.name.name)
        return ''

    def get_tags_names(self):
        if not isinstance(self.filter_term, list):
            return []
        tag_names = [self._get_tag_name_by_id(tag_id) for tag_id in self.filter_term]
        return [name for name in tag_names if isinstance(name, str) and name]

    def op_has_any_of(self):
        return self._list_condition('in', self.get_tags_names())

    def op_has_none_of(self):
        return self._list_condition('has none of', self.get_tags_names())

    def op_has_all_of(self):
        return self._list_condition('has all of', self.get_tags_names())

    def op_is_exactly(self):
        return self._list_condition('is exactly', self.get_tags_names())


class ArrayOperator(object):

    def __new__(cls, column, filter_item):
        column_data = column.get('data', {})
        column_name = column.get('name', '')

        array_type, array_data = column_data.get('array_type', ''), column_data.get('array_data')
        linked_column = {
            'name': column_name,
            'type': array_type,
            'data': array_data or {}
        }

        if array_type == FormulaResultType.STRING:
            new_column = {
                'name': column_name,
                'type': PropertyTypes.TEXT,
            }
            return TextOperator(new_column, filter_item)

        if array_type == FormulaResultType.BOOL:
            new_column = {
                'name': column_name,
                'type': PropertyTypes.CHECKBOX,
            }
            return CheckBoxOperator(new_column, filter_item)

        if array_type == PropertyTypes.SINGLE_SELECT:
            return MultipleSelectOperator(linked_column, filter_item)

        if array_type in [PropertyTypes.CREATOR, PropertyTypes.LAST_MODIFIER]:
            return CollaboratorOperator(linked_column, filter_item)

        operator = _get_operator_by_type(array_type)
        return operator(linked_column, filter_item)


def _filter2sql(operator):
    support_filter_predicates = operator.SUPPORT_FILTER_PREDICATE
    filter_predicate = operator.filter_predicate
    # no predicate, ignore
    if not filter_predicate:
        return '', []
    # only operator need modifier, date and no filter_term_modifier, ignore
    if isinstance(operator, DateOperator) and not operator.filter_term_modifier:
        return '', []
    if operator.filter_predicate not in support_filter_predicates:
        raise ColumnFilterInvalidError(
            operator.column_name,
            operator.column_type,
            operator.filter_predicate,
            support_filter_predicates,
            "Filter on %(column_name)s invalid: %(column_type)s type column '%(column_name)s' does not support '%(value)s', available predicates are %(available_predicates)s" % {
                'column_type': operator.column_type,
                'column_name': operator.column_name,
                'value': operator.filter_predicate,
                'available_predicates': support_filter_predicates,
            }
        )

    if filter_predicate == FilterPredicateTypes.IS:
        return operator.op_is()
    if filter_predicate == FilterPredicateTypes.IS_NOT:
        return operator.op_is_not()
    if filter_predicate == FilterPredicateTypes.CONTAINS:
        return operator.op_contains()
    if filter_predicate == FilterPredicateTypes.NOT_CONTAIN:
        return operator.op_does_not_contain()
    if filter_predicate == FilterPredicateTypes.EMPTY:
        return operator.op_is_empty()
    if filter_predicate == FilterPredicateTypes.NOT_EMPTY:
        return operator.op_is_not_empty()
    if filter_predicate == FilterPredicateTypes.EQUAL:
        return operator.op_equal()
    if filter_predicate == FilterPredicateTypes.NOT_EQUAL:
        return operator.op_not_equal()
    if filter_predicate == FilterPredicateTypes.GREATER:
        return operator.op_greater()
    if filter_predicate == FilterPredicateTypes.GREATER_OR_EQUAL:
        return operator.op_greater_or_equal()
    if filter_predicate == FilterPredicateTypes.LESS:
        return operator.op_less()
    if filter_predicate == FilterPredicateTypes.LESS_OR_EQUAL:
        return operator.op_less_or_equal()
    if filter_predicate == FilterPredicateTypes.IS_EXACTLY:
        return operator.op_is_exactly()
    if filter_predicate == FilterPredicateTypes.IS_ANY_OF:
        return operator.op_is_any_of()
    if filter_predicate == FilterPredicateTypes.IS_NONE_OF:
        return operator.op_is_none_of()
    if filter_predicate == FilterPredicateTypes.IS_ON_OR_AFTER:
        return operator.op_is_on_or_after()
    if filter_predicate == FilterPredicateTypes.IS_AFTER:
        return operator.op_is_after()
    if filter_predicate == FilterPredicateTypes.IS_ON_OR_BEFORE:
        return operator.op_is_on_or_before()
    if filter_predicate == FilterPredicateTypes.IS_BEFORE:
        return operator.op_is_before()
    if filter_predicate == FilterPredicateTypes.IS_WITHIN:
        return operator.op_is_within()
    if filter_predicate == FilterPredicateTypes.HAS_ALL_OF:
        return operator.op_has_all_of()
    if filter_predicate == FilterPredicateTypes.HAS_ANY_OF:
        return operator.op_has_any_of()
    if filter_predicate == FilterPredicateTypes.HAS_NONE_OF:
        return operator.op_has_none_of()
    if filter_predicate == FilterPredicateTypes.INCLUDE_ME:
        return operator.op_include_me()
    if filter_predicate == FilterPredicateTypes.IS_CURRENT_USER_ID:
        return operator.op_is_current_user_id()
    return '', []


def _get_operator_by_type(column_type):

    if column_type in [
        PropertyTypes.TEXT,
        PropertyTypes.URL,
        PropertyTypes.AUTO_NUMBER,
        PropertyTypes.EMAIL,
        PropertyTypes.GEOLOCATION,
        PropertyTypes.FILE_NAME
    ]:
        return TextOperator

    if column_type in [
        PropertyTypes.DURATION,
        PropertyTypes.NUMBER,
        PropertyTypes.RATE
    ]:
        return NumberOperator

    if column_type == PropertyTypes.CHECKBOX:
        return CheckBoxOperator

    if column_type in [
        PropertyTypes.DATE,
        PropertyTypes.CTIME,
        PropertyTypes.MTIME
    ]:
        return DateOperator

    if column_type == PropertyTypes.SINGLE_SELECT:
        return SingleSelectOperator

    if column_type == PropertyTypes.MULTIPLE_SELECT:
        return MultipleSelectOperator

    if column_type == PropertyTypes.COLLABORATOR:
        return CollaboratorOperator

    if column_type in [
        PropertyTypes.CREATOR,
        PropertyTypes.LAST_MODIFIER,
    ]:
        return CreatorOperator

    if column_type in [
        PropertyTypes.FILE,
        PropertyTypes.IMAGE,
        PropertyTypes.LONG_TEXT,
    ]:
        return FileOperator

    if column_type == PropertyTypes.TAGS:
        return TagsOperator

    if column_type == PropertyTypes.LINK:
        return ArrayOperator

    return None


class SQLGenerator(object):

    def __init__(self, table, columns, view, start=0, limit=0, other_params={'username': '', 'id_in_org': '', 'tags_data': {}}):
        self.table = table
        self.table_name = table.name
        self.view = view
        self.columns = columns
        if '`' in self.table_name:
            raise SQLGeneratorOptionInvalidError('table name is invalid.')
        self.start = start
        self.limit = limit
        self.username = other_params.get('username', '')
        self.id_in_org = other_params.get('id_in_org', '')
        self.tags_data = other_params.get('tags_data', {})

    def _get_column_by_key(self, col_key):
        for col in self.columns:
            if col.get('key') == col_key:
                return col
        return None

    def _get_column_by_name(self, col_name):
        for col in self.columns:
            if col.get('name') == col_name:
                return col
        return None

    def sort_2_sql(self):
        condition_sorts = self.view.get('sorts', [])
        order_header = 'ORDER BY '
        clauses = []
        if condition_sorts:
            for sort in condition_sorts:
                column_key = sort.get('column_key', '')
                column_name = sort.get('column_name', '')
                sort_type = 'ASC' if sort.get('sort_type', 'DESC') == 'up' else 'DESC'
                column = self._get_column_by_key(column_key)
                if not column:
                    column = self._get_column_by_name(column_name)
                    if not column:
                        if column_key in ['_ctime', '_mtime']:
                            order_condition = '%s %s' % (column_key, sort_type)
                            clauses.append(order_condition)
                            continue
                        else:
                            continue

                col_name = column.get('name')
                if '`' in str(col_name or ''):
                    raise SQLGeneratorOptionInvalidError('column name is invalid.')
                order_condition = '`%s` %s' % (col_name, sort_type)
                clauses.append(order_condition)
        if not clauses:
            column_name = self.table.columns.file_ctime.name
            if '`' in column_name:
                raise SQLGeneratorOptionInvalidError('column name is invalid.')
            return f' ORDER BY `{column_name}`'

        return "%s%s" % (
            order_header,
            ', '.join(clauses)
        )

    def _get_column_type(self, column):
        key = column.get('key', '')
        column_type = column.get('type', '')

        if key == PrivatePropertyKeys.FILE_CTIME:
            return PropertyTypes.CTIME
        if key == PrivatePropertyKeys.MTIME or key == PrivatePropertyKeys.FILE_MTIME:
            return PropertyTypes.MTIME
        if key == PrivatePropertyKeys.CREATOR or key == PrivatePropertyKeys.FILE_CREATOR:
            return PropertyTypes.CREATOR
        if key == PrivatePropertyKeys.LAST_MODIFIER or key == PrivatePropertyKeys.FILE_MODIFIER:
            return PropertyTypes.LAST_MODIFIER
        if key == PrivatePropertyKeys.FILE_NAME:
            return PropertyTypes.FILE_NAME
        if key == PrivatePropertyKeys.IS_DIR:
            return PropertyTypes.CHECKBOX
        if key == PrivatePropertyKeys.FILE_COLLABORATORS:
            return PropertyTypes.COLLABORATOR
        if key == PrivatePropertyKeys.FILE_EXPIRE_TIME:
            return PropertyTypes.DATE
        if key == PrivatePropertyKeys.FILE_KEYWORDS:
            return PropertyTypes.TEXT
        if key == PrivatePropertyKeys.FILE_DESCRIPTION:
            return PropertyTypes.LONG_TEXT
        if key == PrivatePropertyKeys.FILE_EXPIRED:
            return PropertyTypes.CHECKBOX
        if key == PrivatePropertyKeys.FILE_STATUS:
            return PropertyTypes.SINGLE_SELECT
        if key == PrivatePropertyKeys.LOCATION:
            return PropertyTypes.GEOLOCATION
        if key == PrivatePropertyKeys.OWNER:
            return PropertyTypes.COLLABORATOR
        if key == PrivatePropertyKeys.TAGS:
            return PropertyTypes.TAGS
        return column_type

    def _generator_filters_sql(self, filters, filter_conjunction='And'):
        if not filters:
            return '', []
        if not isinstance(filter_conjunction, str):
            raise SQLGeneratorOptionInvalidError('filter_conjunction is invalid.')
        conjunction = filter_conjunction.strip().upper()
        if conjunction not in ('AND', 'OR'):
            raise SQLGeneratorOptionInvalidError('filter_conjunction is invalid.')

        filter_string_list = []
        sql_params = []
        for filter_item in filters:
            column_key = filter_item.get('column_key')
            column_name = filter_item.get('column_name')
            # skip when the column key or name is missing
            if not (column_key or column_name):
                continue
            column = column_key and self._get_column_by_key(column_key)
            if not column:
                column = column_name and self._get_column_by_name(column_name)
            # skip when the column is deleted
            if not column:
                logger.warning('Column not found column_key: %s column_name: %s' % (column_key, column_name))
                continue
            if '`' in str(column.get('name', '')):
                raise SQLGeneratorOptionInvalidError('column name is invalid.')

            if filter_item.get('filter_predicate') == 'include_me':
                filter_item = dict(filter_item, filter_term=[self.username])
            if filter_item.get('filter_predicate') == 'is_current_user_ID':
                filter_item = dict(filter_item, filter_term=self.id_in_org)

            column_type = self._get_column_type(column)
            column = dict(column, type=column_type)
            operator_cls = _get_operator_by_type(column_type)
            if not operator_cls:
                raise ValueError('filter: %s not support to sql' % filter_item)
            if column_type == PropertyTypes.TAGS:
                operator = operator_cls(column, filter_item, self.tags_data)
            else:
                operator = operator_cls(column, filter_item)
            sql_condition, params = _filter2sql(operator)
            if not sql_condition:
                continue
            filter_string_list.append(sql_condition)
            sql_params.extend(params)

        return (' %s ' % conjunction).join(filter_string_list), sql_params

    def _basic_filters_sql(self):
        basic_filters = self.view.get('basic_filters', [])
        view_type = self.view.get('type', 'table')
        filter_conjunction = 'AND'
        if not basic_filters:
            return '', []

        filters = []
        for filter_item in basic_filters:
            filter_item = filter_item.copy()
            column_key = filter_item.get('column_key')
            if column_key == PrivatePropertyKeys.IS_DIR:
                filter_term = filter_item.get('filter_term', 'all')
                if filter_term == 'file':
                    filter_item['filter_term'] = False
                elif filter_term == 'folder':
                    filter_item['filter_term'] = True
                else:
                    continue
                filters.append(filter_item)
            elif column_key == PrivatePropertyKeys.FILE_TYPE:
                if view_type == ViewType.GALLERY or view_type == ViewType.MAP:
                    filter_term = filter_item.get('filter_term', 'picture')
                    if filter_term == 'picture':
                        filter_item['filter_term'] = '_picture'
                    elif filter_term == 'video':
                        filter_item['filter_term'] = '_video'
                    else:
                        filter_item['filter_predicate'] = 'is_any_of'
                        filter_item['filter_term'] = ['_picture', '_video']
                filters.append(filter_item)
            elif column_key == PrivatePropertyKeys.PARENT_DIR:
                filter_term = filter_item.get('filter_term')

                if isinstance(filter_term, list):
                    if '/' in filter_term:
                        continue
                    if len(filter_term) == 0:
                        continue
                filter_item['filter_term'] = filter_term
                filters.append(filter_item)
            else:
                filters.append(filter_item)

        return self._generator_filters_sql(filters, filter_conjunction)

    def _filters_sql(self):
        filters = self.view.get('filters', [])
        filter_conjunction = self.view.get('filter_conjunction', 'And')
        return self._generator_filters_sql(filters, filter_conjunction)

    def _filter_2_sql(self):
        basic_filters_sql, basic_filters_params = self._basic_filters_sql()
        filters_sql, filters_params = self._filters_sql()

        if basic_filters_sql and filters_sql:
            return "WHERE (%s) AND (%s)" % (basic_filters_sql, filters_sql), basic_filters_params + filters_params
        if basic_filters_sql:
            return "WHERE %s" % basic_filters_sql, basic_filters_params
        if filters_sql:
            return "WHERE %s" % filters_sql, filters_params
        return '', []

    @staticmethod
    def _parse_limit_bound(value, name):
        if value is None or value == '':
            return 0
        if isinstance(value, str) and re.fullmatch(r'[0-9]+', value):
            try:
                return int(value)
            except ValueError:
                pass
        if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
            return value
        raise SQLGeneratorOptionInvalidError('%s is invalid.' % name)

    def _limit_2_sql(self):
        start = self._parse_limit_bound(self.start, 'start')
        limit = self._parse_limit_bound(self.limit, 'limit')
        return "LIMIT %s, %s" % (start, limit or 100)

    def to_sql(self):
        sql = "%s `%s`" % ("SELECT * FROM", self.table_name)
        filter_clause, sql_params = self._filter_2_sql()
        sort_clause = self.sort_2_sql()
        limit_clause = self._limit_2_sql()

        if filter_clause:
            sql = "%s %s" % (sql, filter_clause)
        if sort_clause:
            sql = "%s %s" % (sql, sort_clause)
        if limit_clause:
            sql = "%s %s" % (sql, limit_clause)
        return sql, sql_params


def view_data_2_sql(table, columns, view, start, limit, params):
    """Generate SQL and its query parameters."""
    sql_generator = SQLGenerator(table, columns, view, start, limit, params)
    return sql_generator.to_sql()

def sort_data_2_sql(table, columns, sorts):
    """ sorts to sql """
    sql_generator = SQLGenerator(table, columns, {'sorts': sorts})
    return sql_generator.sort_2_sql()
