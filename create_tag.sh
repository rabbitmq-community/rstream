#/bin/bash

version=$1
regex="^([0-9]+)\.([0-9]+)\.([0-9]+)(-(alpha|beta|rc)\.[0-9]+)?$"
tag="v$version"

if [[ ! $version =~ $regex ]]; then
    echo "Invalid version format: $version"
    exit 1
fi

echo ""
echo "Updating pyproject.toml version to $version"
sed -E -i.bak "s/^version = \".*\"/version = \"$version\"/" pyproject.toml && rm -f pyproject.toml.bak
if ! grep -q "^version = \"$version\"" pyproject.toml; then
    echo "Failed to update version in pyproject.toml"
    exit 1
fi
if ! git diff --quiet pyproject.toml; then
    git add pyproject.toml && git commit -m "bump version to $version" || exit 1
fi

echo ""
echo "Creating and pushing tag $tag"
git tag -a -s  -m "rstream $tag" $tag && git push && git push --tags
