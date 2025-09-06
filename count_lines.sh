#!/bin/bash

# Count lines of code in the project
# Excludes common non-code directories and files

echo "Lines of Code Counter"
echo "===================="
echo

# Function to count lines in files matching a pattern
count_lines() {
    local pattern="$1"
    local description="$2"
    local count=$(find . -type f -name "$pattern" \
        -not -path "*/node_modules/*" \
        -not -path "*/.git/*" \
        -not -path "*/dist/*" \
        -not -path "*/build/*" \
        -not -path "*/.next/*" \
        -not -path "*/coverage/*" \
        -not -path "*/.cache/*" \
        -not -path "*/vendor/*" \
        -exec wc -l {} \; 2>/dev/null | awk '{sum+=$1} END {print sum}')
    
    if [ -z "$count" ]; then
        count=0
    fi
    
    printf "%-20s %8d lines\n" "$description:" "$count"
    return $count
}

# Count different file types
count_lines "*.js" "JavaScript"
js_count=$?

count_lines "*.jsx" "JSX"
jsx_count=$?

count_lines "*.ts" "TypeScript"
ts_count=$?

count_lines "*.tsx" "TSX"
tsx_count=$?

count_lines "*.py" "Python"
py_count=$?

count_lines "*.java" "Java"
java_count=$?

count_lines "*.c" "C"
c_count=$?

count_lines "*.cpp" "C++"
cpp_count=$?

count_lines "*.h" "Headers"
h_count=$?

count_lines "*.go" "Go"
go_count=$?

count_lines "*.rs" "Rust"
rs_count=$?

count_lines "*.swift" "Swift"
swift_count=$?

count_lines "*.rb" "Ruby"
rb_count=$?

count_lines "*.php" "PHP"
php_count=$?

count_lines "*.css" "CSS"
css_count=$?

count_lines "*.scss" "SCSS"
scss_count=$?

count_lines "*.html" "HTML"
html_count=$?

count_lines "*.json" "JSON"
json_count=$?

count_lines "*.xml" "XML"
xml_count=$?

count_lines "*.md" "Markdown"
md_count=$?

count_lines "*.yml" "YAML"
yml_count=$?

count_lines "*.yaml" "YAML (yaml)"
yaml_count=$?

count_lines "*.sh" "Shell"
sh_count=$?

echo "--------------------"

# Calculate total
total=$(find . -type f \( \
    -name "*.js" -o -name "*.jsx" -o -name "*.ts" -o -name "*.tsx" \
    -o -name "*.py" -o -name "*.java" -o -name "*.c" -o -name "*.cpp" \
    -o -name "*.h" -o -name "*.go" -o -name "*.rs" -o -name "*.swift" \
    -o -name "*.rb" -o -name "*.php" -o -name "*.css" -o -name "*.scss" \
    -o -name "*.html" -o -name "*.json" -o -name "*.xml" -o -name "*.md" \
    -o -name "*.yml" -o -name "*.yaml" -o -name "*.sh" \
    \) \
    -not -path "*/node_modules/*" \
    -not -path "*/.git/*" \
    -not -path "*/dist/*" \
    -not -path "*/build/*" \
    -not -path "*/.next/*" \
    -not -path "*/coverage/*" \
    -not -path "*/.cache/*" \
    -not -path "*/vendor/*" \
    -exec wc -l {} \; 2>/dev/null | awk '{sum+=$1} END {print sum}')

if [ -z "$total" ]; then
    total=0
fi

printf "%-20s %8d lines\n" "TOTAL" "$total"