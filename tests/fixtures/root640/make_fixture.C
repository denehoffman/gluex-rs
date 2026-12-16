// Regenerate with ROOT 6.40.00: root -l -b -q tests/fixtures/root640/make_fixture.C
// The Python tests use the checked-in file without a CERN ROOT installation.
#include <TFile.h>
#include <TTree.h>

void make_fixture() {
    TFile original("tests/fixtures/amptools_native_float_arrays.root", "READ");
    auto *kin = original.Get<TTree>("kin");
    TFile file("tests/fixtures/root640/events.root", "RECREATE");
    kin->CloneTree()->Write();

    TTree nt("nt", "FSRoot mixed precision");
    Float_t zero = 0, beam = 9, second = 2;
    Double_t first = 1 + 0x1p-37, weight = 1.25;
    nt.Branch("EnPB", &beam);
    nt.Branch("PzPB", &beam);
    nt.Branch("EnP1", &first);
    nt.Branch("EnP2", &second);
    for (auto name : {"PxPB", "PyPB", "PxP1", "PyP1", "PzP1", "PxP2", "PyP2", "PzP2"})
        nt.Branch(name, &zero);
    nt.Branch("weight", &weight);
    nt.Fill();
    second = 3;
    weight = -0.5;
    nt.Fill();
    // A short branch must only fail validation if selected.
    nt.Branch("shortWeight", &weight)->Fill();
    nt.Write();
}
