
## Put your own in its place

Delete what is the example's, and write the application anew from your own protos:

    rm -r proto/shop src/{package}/order*.py tests/test_order*.py tests/test_rules.py
    rm README.md angzarr.yaml src/{package}/__main__.py

Put your `.proto` files below `proto/`, and run `angzarr scaffold app --lang python`. It
writes those three files for your components, and a file for the logic of each.
