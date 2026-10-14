----- MODULE t4 -----
EXTENDS Naturals
CONSTANTS NNodes,          \* number of servers
          MaxLogLen        \* log bound
Servers == 1..NNodes
VARIABLE x
Init == x = 0
Next == x' = x
=====
