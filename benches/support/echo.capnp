# The part of a node's interfaces the comparison and the interoperability tests need, with
# their identifiers and ordinals (see NOTICE).
# `echo_capnp.rs` is what `capnp compile -orust` gives for this file.

@0xe1f6a3b5c2d49087;

interface Init @0x8838c700ba5cba65 {
    construct @0 (threadMap :ThreadMap) -> (threadMap :ThreadMap);
    makeEcho @1 (context :Context) -> (result :Echo);
}

interface Echo @0xd36b89640dc94399 {
    destroy @0 (context :Context) -> ();
    echo @1 (context :Context, echo :Text) -> (result :Text);
}

interface ThreadMap @0xee5e37179ad9dc9d {
    makeThread @0 (name :Text) -> (result :Thread);
}

interface Thread @0x81c1e2600d0b56c5 {
    getName @0 () -> (result :Text);
}

struct Context {
    thread @0 :Thread;
    callbackThread @1 :Thread;
}

struct Transactions {
    items @0 :List(Data);
}
