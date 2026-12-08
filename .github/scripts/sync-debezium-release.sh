#!/usr/bin/env bash
set -euo pipefail

fork_repo=risingwavelabs/debezium
submodule=java/debezium
branch_key=submodule.java/debezium.branch
stable_version='(0|[1-9][0-9]*)'

fail() {
    echo "::error::$*" >&2
    exit 1
}

debezium_sha() {
    git ls-tree "$1" -- "$submodule" | awk '$1 == "160000" {print $3}'
}

resolve_source() {
    local source_ref source_sha target_ref target_branch='' sha
    case "$GITHUB_EVENT_NAME" in
        create) source_ref=$(jq -er '.ref' "$GITHUB_EVENT_PATH") ;;
        release)
            source_ref=$(jq -er '.release.tag_name' "$GITHUB_EVENT_PATH")
            ;;
        workflow_dispatch) source_ref="$INPUT_REF" ;;
        *) fail "Unsupported event: $GITHUB_EVENT_NAME" ;;
    esac

    if [[ "$source_ref" =~ ^release-($stable_version\.$stable_version(-[a-zA-Z0-9._-]+)?)$ && "$GITHUB_EVENT_NAME" != release ]]; then
        target_ref="heads/release-risingwave-${BASH_REMATCH[1]}"
        target_branch="$source_ref"
        source_sha="$GITHUB_SHA"
        if [[ "$GITHUB_EVENT_NAME" == workflow_dispatch ]]; then
            [[ "$CUT_SHA" =~ ^[0-9a-f]{40}$ ]] || fail "Provide the original cut commit as cut_sha"
            case "$(gh api "repos/$GITHUB_REPOSITORY/compare/$CUT_SHA...$source_ref" --jq .status)" in
                identical|ahead) ;;
                *) fail "$CUT_SHA is not on $source_ref" ;;
            esac
            source_sha="$CUT_SHA"
        fi
    elif [[ "$source_ref" =~ ^v($stable_version\.$stable_version\.$stable_version)$ && "$GITHUB_EVENT_NAME" != create ]]; then
        target_ref="tags/release-at-risingwave-${BASH_REMATCH[1]}"
        source_sha="$GITHUB_SHA"
        if [[ "$GITHUB_EVENT_NAME" == workflow_dispatch ]]; then
            [[ "$(gh release view "$source_ref" --json isDraft,isPrerelease --jq '(.isDraft or .isPrerelease)')" == false ]] ||
                fail "$source_ref must be a published stable release"
            source_sha="refs/tags/$source_ref"
        fi
    else
        [[ "$GITHUB_EVENT_NAME" != workflow_dispatch ]] || fail "Expected release-X.Y or vX.Y.Z"
        echo "Ignoring ref $source_ref"
        return
    fi

    git fetch --no-tags --depth=1 origin "$source_sha"
    sha=$(debezium_sha FETCH_HEAD)
    if [[ -z "$sha" ]]; then
        echo "$source_ref does not use the Debezium submodule"
        return
    fi
    local url
    url=$(git config --blob FETCH_HEAD:.gitmodules --get submodule.java/debezium.url)
    [[ "$url" == "https://github.com/$fork_repo.git" ]] || fail "Unexpected Debezium submodule remote"

    {
        echo "debezium_sha=$sha"
        echo "fork_ref=$target_ref"
        echo "release_branch=$target_branch"
    } >> "$GITHUB_OUTPUT"
}

require_fork_ancestor() {
    local sha="$1" branch="$2" status
    status=$(gh api "repos/$fork_repo/compare/$sha...$branch" --jq .status)
    [[ "$status" == identical || "$status" == ahead ]] ||
        fail "$branch does not contain $sha"
}

create_fork_ref() {
    local ref json type sha
    ref="repos/$fork_repo/git/ref/$FORK_REF"
    if ! json=$(gh api "$ref" 2>/dev/null); then
        if gh api --method POST "repos/$fork_repo/git/refs" \
            -f ref="refs/$FORK_REF" -f sha="$DEBEZIUM_SHA" --silent; then
            echo "Created $FORK_REF at $DEBEZIUM_SHA"
            return
        fi
        # A concurrent run may have created the ref.
        json=$(gh api "$ref")
    fi

    if [[ "$FORK_REF" == heads/* ]]; then
        require_fork_ancestor "$DEBEZIUM_SHA" "${FORK_REF#heads/}"
    else
        read -r type sha <<< "$(jq -er '.object | [.type, .sha] | @tsv' <<< "$json")"
        while [[ "$type" == tag ]]; do
            read -r type sha <<< "$(gh api "repos/$fork_repo/git/tags/$sha" --jq '.object | [.type, .sha] | @tsv')"
        done
        [[ "$type" == commit && "$sha" == "$DEBEZIUM_SHA" ]] ||
            fail "$FORK_REF already exists at a different object ($sha)"
    fi
    echo "Verified existing $FORK_REF"
}

configure_branch() {
    local fork_branch="${FORK_REF#heads/}" automation_branch="automation/debezium-$RELEASE_BRANCH"
    local release_commit sha branch base_commit automation_head='' config pr_url
    git fetch --no-tags --depth=1 origin "refs/heads/$RELEASE_BRANCH"
    release_commit=$(git rev-parse FETCH_HEAD)
    sha=$(debezium_sha "$release_commit")
    [[ -n "$sha" ]] || fail "$RELEASE_BRANCH no longer pins a Debezium commit"
    require_fork_ancestor "$sha" "$fork_branch"
    branch=$(git config --blob "$release_commit:.gitmodules" --get "$branch_key")
    if [[ "$branch" == "$fork_branch" ]]; then
        echo "$RELEASE_BRANCH already uses $fork_branch"
        return
    fi

    base_commit="$release_commit"
    if git ls-remote --exit-code --heads origin "refs/heads/$automation_branch" >/dev/null; then
        git fetch --no-tags --depth=1 origin "refs/heads/$automation_branch"
        automation_head=$(git rev-parse FETCH_HEAD)
        # Use the PR's merge base so release commits added since the first attempt can coexist.
        base_commit=$(gh api "repos/$GITHUB_REPOSITORY/compare/$release_commit...$automation_head" \
            --jq .merge_base_commit.sha)
        git fetch --no-tags --depth=1 origin "$base_commit"
    fi

    config=$(mktemp)
    git show "$base_commit:.gitmodules" > "$config"
    git config -f "$config" "$branch_key" "$fork_branch"
    if [[ -n "$automation_head" ]]; then
        local expected_blob automation_entry
        expected_blob=$(git hash-object "$config")
        rm "$config"
        automation_entry=$(git ls-tree "$automation_head" -- .gitmodules)
        [[ "$(git diff --name-only --no-renames --ignore-submodules=none "$base_commit" "$automation_head")" == .gitmodules &&
           "$automation_entry" == "100644 blob $expected_blob"$'\t.gitmodules' ]] ||
            fail "Unexpected contents on $automation_branch"

        pr_url=$(gh pr list --repo "$GITHUB_REPOSITORY" --base "$RELEASE_BRANCH" --head "$automation_branch" \
            --json url --jq '.[0].url // empty')
        if [[ -n "$pr_url" ]]; then
            echo "Configuration PR already open: $pr_url"
            return
        fi
    else
        local tree commit
        tree=$(jq -n --arg base_tree "$(git rev-parse "$release_commit^{tree}")" --rawfile content "$config" \
            '{base_tree: $base_tree, tree: [{path: ".gitmodules", mode: "100644", type: "blob", content: $content}]}' |
            gh api "repos/$GITHUB_REPOSITORY/git/trees" --input - --jq .sha)
        rm "$config"
        commit=$(gh api --method POST "repos/$GITHUB_REPOSITORY/git/commits" \
            -f tree="$tree" -f "parents[]=$release_commit" \
            -f message="ci: use $fork_branch for Debezium" --jq .sha)
        gh api --method POST "repos/$GITHUB_REPOSITORY/git/refs" \
            -f ref="refs/heads/$automation_branch" -f sha="$commit" --silent
    fi

    gh pr create --repo "$GITHUB_REPOSITORY" --base "$RELEASE_BRANCH" --head "$automation_branch" \
        --title "ci: use $fork_branch for Debezium" \
        --body "Configure the Debezium maintenance branch for $RELEASE_BRANCH. The submodule commit is unchanged."
}

case "${1:-}" in
    resolve) resolve_source ;;
    create-fork-ref) create_fork_ref ;;
    configure-branch) configure_branch ;;
    *) fail "Expected resolve, create-fork-ref, or configure-branch" ;;
esac
