import pytest
from claims_pipeline import runtime as RT
from claims_pipeline.errors import PipelineError

ALL = ["claims", "members", "providers"]


@pytest.mark.parametrize("raw", ["", "   ", "[]", " [] ", "null", "None", "all", "latest"])
def test_empty_tokens_mean_all_datasets(raw):
    assert RT.parse_dataset_list(raw, ALL) == ALL          # ADF cannot send an empty value: '[]' must not mean 'nothing'


def test_explicit_lists():
    assert RT.parse_dataset_list('["claims"]', ALL) == ["claims"]
    assert RT.parse_dataset_list("claims, members", ALL) == ["claims", "members"]


def test_bad_dataset_name_is_rejected():
    with pytest.raises(PipelineError):
        RT.parse_dataset_list('["claims; drop table x"]', ALL)
